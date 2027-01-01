"""A contained run through the real preparation, credential and server gate: only the HTTP
edge is replaced."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from uuid import uuid4

import httpx
import jwt
import pytest
from daimon.core._models import AgentToolRuleRecord, McpToken, Routine
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import AgentRef, Place, Subject, Surface
from daimon.core.contained_run import (
    LISTING_UNDECIDED,
    ContainedClaim,
    ContainedRun,
    RunIdentity,
    kind_rules,
)
from daimon.core.direct_messages import DirectMessageAccessRevoked
from daimon.core.execution_grant import current_execution, current_routine_start_private
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM, NO_CONFIRMATION_LABEL, token_jti
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.routine_approval import revision_now
from daimon.core.stores import contained_sessions
from daimon.core.stores.domain import Role
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn import runtimes, template_mcp
from daimon.core.turn.admission import AdmissionGrant, counterpart_pin
from daimon.core.turn.carry_over import thread_predecessor
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.contained_entrance import contained_pair
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError
from daimon.core.turn.gemini_deployment import (
    _contained_check,  # pyright: ignore[reportPrivateUsage]
    load_gemini_deployment,
)
from daimon.core.turn.prepare import ContinuityOutcome, bind_session_impl
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.template_mcp import (
    TemplateMCPCredential,
    consented_catalogue,
)
from daimon.core.turn_origin import execution_origin, turn_origin
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import (
    new_routine,
    new_routine_execution,
    set_routine_private,
    update_routine_execution,
)
from daimon.testing.coordination import wait_parked
from daimon.testing.hang_limit import hang_limit
from daimon.testing.settings_mock import bare_settings
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.ids import ThreadRef
from mux.errors import ContainmentRefused, ScopeViolation
from mux.profiles import INLINE_REUSE, MANAGED_AGENTS, PROFILES
from mux.state.lease import Slot
from mux.state.store import released_successor
from sqlalchemy import event, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.util import await_only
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
# Every run here is a private job's, whose place is its owner's chat on Discord.
OWNERS_CHAT = {"platform": "discord", "place": ("dm:private", "dm:private")}
CONTAINED_PARAMS = {**PARAMS, **OWNERS_CHAT, "keys": True, "agent_id": "agent_contained"}


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    """Every test here runs as `CONTAINED_PARAMS`, unless it names another setup itself."""
    named = [mark.args[0] for mark in metafunc.definition.iter_markers("parametrize")]
    if "switched_request" in metafunc.fixturenames and "switched_request" not in named:
        metafunc.parametrize("switched_request", [CONTAINED_PARAMS], indirect=True)


STAND_IN = {
    "type": "function",
    "name": "daimon_no_tools",
    "description": "No tools are available. Never call this; answer directly.",
    "parameters": {"type": "object", "properties": {}},
}


def deployed_server(switched_request, **configured):
    """The server as it is deployed: its own verifier, gate, listing and tools. What is
    `configured` beside the least it needs registers more of them."""
    from daimon.adapters.mcp.server import create_mcp_app

    request, _, _, _, _, router, *_ = switched_request
    router.add_agent_list(request.admission.agent)
    deps = request.deps
    rules = ToolSafetyPolicy(enabled=True, agent_rules=True)
    settings = bare_settings().model_copy(
        update={"mcp": deps.mcp, "tool_safety": rules, **configured}
    )
    return create_mcp_app(
        settings=settings, sessionmaker=deps.sessionmaker, anthropic=deps.anthropic
    )


@pytest.fixture
async def source_mcp(switched_request):
    return deployed_server(switched_request)


async def contained(request, *, tools=frozenset({"now"}), chat="456"):
    """The request as a private job's fire, with its policy and live rows, and the chat with its
    owner that Discord opened for it."""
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
        request.thread_id,
        owner.platform,
    )
    policy = ContainedRun(
        "private_job", tools, frozenset(), (), (), agent_id=run.agent_id, own_url=OWN
    )
    place = Place(channel_id=request.thread_id)
    grant = AdmissionGrant(
        tenant_id=request.tenant_id,
        subject=Subject(platform_user_id=owner.external_id),
        surface=Surface.DM,
        turn_place=place,
        agent=AgentRef.of(request.admission.agent.name),
        run_place=place,
        channel_id=request.thread_id,
        thread_id=request.thread_id,
        is_dm=True,
        act_for_creator=True,
        platform=request.platform,
    )
    relay = DmRoutineRelay(
        routine.id, owner.external_id, execution, live.updated_at.isoformat(), chat
    )
    config = request.admission.config.model_copy(update={"responder_ma_agent_id": run.agent_id})
    admission = replace(
        request.admission,
        config=config,
        contained=policy,
        contained_identity=run,
        grant=grant,
        origin_channel_id=request.thread_id,
        origin_thread_id=request.thread_id,
        private_dm_id=request.thread_id,
        dm_routine_relay=None if chat is None else relay,
    )
    # An unattended turn on this provider runs only where the host's call gate is on.
    features = {"host_call_gate": "on", "provider_private_jobs": "on"}
    settings = bare_settings().model_copy(update={"features": features})
    deps = replace(request.deps, settings=settings)
    return replace(request, deps=deps, admission=admission), (routine.id, execution)


@contextmanager
def firing(fire):
    held, private = current_execution.set(fire), current_routine_start_private.set(True)
    try:
        yield
    finally:
        current_routine_start_private.reset(private)
        current_execution.reset(held)


async def bound(request):
    return await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=True,
    )


async def pinned(request):
    """The turn's provider copy, as admission reads it before the turn is prepared."""
    return await counterpart_pin(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        now=datetime.now(UTC),
    )


async def sent(request, prepared, key="contained", *, attended=False, origin="routine"):
    """The turn as a job's runner drives it: unattended, and a private job from the row that
    places it in its owner's chat."""
    admission, place = request.admission, nullcontext()
    if admission.contained is not None:
        place = turn_origin(
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            account_id=admission.account_id,
            platform=request.platform,
            parent_channel_id=request.thread_id,
            thread_id=request.thread_id,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.agent.name,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            attended=attended,
            own_dm_reach=True,
        )

    async def no_recovery():
        pytest.fail("a contained run changed its admitted source or session")

    run = run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=request.tenant_id,
        platform=request.platform,
        thread_id=request.thread_id,
        external_user_id=request.external_user_id,
        user_message="Do the job",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=no_recovery,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key=key,
        attended=attended,
        origin=origin,
    )
    async with place:
        return await run


def posted(calls, suffix: str) -> list[dict]:
    return [
        json.loads(c.content) for c in calls if c.method == "POST" and c.url.path.endswith(suffix)
    ]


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
    [
        {
            **PARAMS,
            **OWNERS_CHAT,
            "agent_id": "agent_contained",
            "isolated": True,
            "connections": "on",
        }
    ],
    indirect=True,
)
async def test_an_isolated_agents_run_is_granted_what_its_policy_names(template) -> None:
    """Its policy took from it what such an agent does without (`private_tool_names`)."""
    ordinary, *_ = template
    request, _ = await contained(ordinary, tools=frozenset({"now", "use_tool"}))
    selected, _ = await _prepared(request)
    grant = request.admission.contained.granted(selected.target_spec)
    assert grant.daimon_tools == frozenset({"now", "use_tool"})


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
        credential.catalogue = frozenset()  # Its agent mounts no server of Daimon's.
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
def _unreadable(request, table: str, words: str | None = None, *, only: int | None = None):
    """The database fails every read of `table`, or every statement with these `words`:
    each of them, or the one that `only` counts."""
    seen = 0

    def fail(_connection, _cursor, statement, *_rest) -> None:
        nonlocal seen
        if (words or f"FROM {table}") not in statement:
            return
        seen += 1
        if only in (None, seen):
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
    """The run's tool list as `listing` answers the request for it, at the HTTP edge."""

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
            result = await listing(call)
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

    async def listing(_: httpx.Request) -> dict:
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

    async def listing(_: httpx.Request) -> dict:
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
        # A cancelled caller leaves at once; its mint then ends what it made.
        mints = _running("provider_turn.credential_mint")
        async with hang_limit("the mint's own cleanup"):
            await asyncio.gather(*mints, return_exceptions=True)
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


@pytest.mark.parametrize("state", ["unread", "ended"])
async def test_an_authority_the_server_cannot_read_is_not_one_that_ended(
    template, source_mcp, monkeypatch, state
) -> None:
    """Only the server's read fails; the one before the credential is given succeeds."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    lists = []

    async def listing(call: httpx.Request) -> dict:
        token = call.headers["Authorization"].removeprefix("Bearer ")
        # It looks the owner up for the turn's place, for the authority, and for the list's place.
        owner = "FROM platform_principals \nWHERE platform_principals.tenant_id"
        unread = _unreadable(request, "", owner, only=2) if state == "unread" else nullcontext()
        with unread:
            answer = await mcp_session(source_mcp, token=token, method="tools/list")
        lists.append(answer["result"])
        return answer["result"]

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        if state == "ended":  # The run's owner is nobody of this workspace any more.
            async with request.deps.sessionmaker.begin() as db:
                await db.delete(await _requester(db, request))
        _edge(monkeypatch, listing)
        with pytest.raises(ScopeViolation, match="invalid scoped MCP credential"):
            await credential.resolve(request.scope, reference, OWN)
    said = {"_meta": {LISTING_UNDECIDED: "read"}} if state == "unread" else {}
    assert lists == [{"tools": [], **said}]
    assert hold.listed is None
    assert await _live_tokens(request) == before


LISTED = {"tools": [{"name": "now", "inputSchema": {"type": "object"}}]}


@pytest.mark.parametrize("when", ["before-it-is-listed", "after-it-is-listed"])
async def test_a_run_without_authority_gets_no_credential(template, monkeypatch, when) -> None:
    """Listed nothing, as a run whose every tool is closed, or all of its grant: it may not act."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)

    async def listing(_: httpx.Request) -> dict:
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


def _regrant(hold, tools) -> None:
    """The checks of the counterpart start again and end with a grant of `tools`, or not at all."""
    grant = hold.verified.grant
    hold.clear()
    if tools:
        hold.verified = VerifiedGrant(replace(grant, daimon_tools=frozenset(tools)))


REGRANTED = {"narrowed": {"now"}, "equal": {"now", "convert"}, "cleared": None}


@pytest.mark.parametrize("tools", REGRANTED.values(), ids=REGRANTED)
async def test_a_credential_ends_with_the_grant_it_was_signed_from(template, tools) -> None:
    """Also with one that says the same: each is a verification of its own."""
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset({"now", "convert"}))
    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        first = await credential.resolve(request.scope, reference, OWN)
        assert await credential.resolve(request.scope, reference, OWN) == first
        assert hold.listed == frozenset({"now", "convert"})
        _regrant(hold, tools)
        if tools is None:
            with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
                await credential.resolve(request.scope, reference, OWN)
            assert hold.listed is None
            assert await _live_tokens(request) == before
            return
        second = await credential.resolve(request.scope, reference, OWN)
        claims = jwt.decode(second, options={"verify_signature": False})
        run = request.admission.contained_identity
        assert claims[CONTAINED_CLAIM] == ContainedClaim.of(hold.verified.grant, run).as_dict()
        assert hold.listed == frozenset(tools)
        assert token_jti(second) != token_jti(first)
        assert await _live_tokens(request) - before == {token_jti(second)}
        await credential.finalize()


@pytest.mark.parametrize(
    ("when", "tools"),
    [
        *(("listed", tools) for tools in REGRANTED.values()),
        ("before_cursor_execute", {"now"}),  # the authority's first read
        ("rollback", {"now"}),  # its answer is there, and its database session is left
    ],
    ids=[*(f"listing-{how}" for how in REGRANTED), "authority-read", "session-left"],
)
async def test_a_grant_that_changes_while_its_credential_is_checked_gives_none(
    template, monkeypatch, when, tools
) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset({"now", "convert"}))
    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    changed = []

    def change(*_rest) -> None:
        if not changed:
            changed.append(when)
            _regrant(hold, tools)

    async def listing(_: httpx.Request) -> dict:
        if when == "listed":
            change()
        else:  # Nothing of the turn reads the database between this answer and the authority.
            event.listen(engine, when, change)
        return LISTED

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        try:
            with pytest.raises(ScopeViolation, match="invalid scoped MCP credential"):
                await credential.resolve(request.scope, reference, OWN)
        finally:
            if when != "listed":
                event.remove(engine, when, change)
    assert changed == [when]
    assert hold.listed is None
    assert await _live_tokens(request) == before


@contextmanager
def _parked(request, words: str):
    """The first statement with these `words` waits for `go`; `there` says that it does."""
    there, go = asyncio.Event(), asyncio.Event()

    def park(_connection, _cursor, statement, *_rest) -> None:
        if words in statement and not there.is_set():
            there.set()
            await_only(go.wait())

    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", park)
    try:
        yield there, go
    finally:
        event.remove(engine, "before_cursor_execute", park)


def _running(name: str) -> list[asyncio.Task]:
    return [task for task in asyncio.all_tasks() if task.get_name() == name]


REFUSED = {"tools": [], "_meta": {LISTING_UNDECIDED: "read"}}


@pytest.mark.parametrize("when", ["listed", "revoked", "stale-revoked", "bound-again"])
async def test_a_caller_that_is_cancelled_leaves_no_credential(template, monkeypatch, when) -> None:
    """It goes at once; the mint ends what it made without the turn's end. Cancelled while the
    credential is listed, is revoked because it was refused, is revoked because the grant
    changed, or is bound to the turn that began, whose renewal still runs."""
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset({"now", "convert"}))
    asked = asyncio.Event()

    async def listing(_: httpx.Request) -> dict:
        if when == "listed":
            asked.set()
            await asyncio.Event().wait()
        return REFUSED

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        if when in ("listed", "revoked"):
            _edge(monkeypatch, listing)
        else:
            await credential.resolve(request.scope, reference, OWN)
            credential.start_turn(True)
        if when == "stale-revoked":
            _regrant(hold, {"now"})
        origin = execution_origin(uuid4()) if when == "bound-again" else nullcontext()
        words = "FROM turn_origins" if when == "bound-again" else "UPDATE mcp_tokens"
        async with hang_limit("the cancelled mint"):
            with origin, _parked(request, words) as (there, go):
                caller = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                await wait_parked(asked if when == "listed" else there, caller, when)
                (mint,) = _running("provider_turn.credential_mint")
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
                assert not mint.done()
                go.set()
                await asyncio.wait({mint})
        assert hold.listed is None
        assert await _live_tokens(request) == before
        assert _running("provider_turn.credential_renew") == []
        await credential.finalize()


async def test_a_cancelled_callers_cleanup_never_ends_the_next_credential(
    template, monkeypatch
) -> None:
    """The refused one is being revoked as its caller is cancelled, and another caller waits:
    it begins when that is done, and its credential is left alone and renewed."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    lists = [REFUSED, LISTED]

    async def listing(_: httpx.Request) -> dict:
        return lists.pop(0)

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        credential.start_turn(True)
        async with hang_limit("both mints"):
            with _parked(request, "UPDATE mcp_tokens") as (there, go):
                first = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                await wait_parked(there, first, "the first one's revocation")
                second = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                first.cancel()
                waited = asyncio.wait({second}, timeout=0.3)  # sleep-ok: the time a mint needs
                done, _ = await waited
                listed, cleaning = len(lists), _running("provider_turn.credential_mint")
                go.set()
                token = await second
                await asyncio.gather(*cleaning, return_exceptions=True)
        assert first.cancelled()
        assert await _live_tokens(request) - before == {token_jti(token)}
        assert hold.listed == frozenset({"now"})
        assert len(_running("provider_turn.credential_renew")) == 1
        assert (done, listed) == (set(), 1), "the second mint waits for the first one's cleanup"
        await credential.finalize()
    assert await _live_tokens(request) == before


async def test_a_mint_that_is_cancelled_as_its_row_is_committed_leaves_none(
    template, monkeypatch
) -> None:
    """The database library finishes a commit behind a caller that is cancelled. The mint waits
    for it, so that it finds the row it has to revoke; the next one's is then the only one."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    signing, there, go = [], asyncio.Event(), asyncio.Event()

    def signed(_connection, _cursor, statement, *_rest) -> None:
        if "INSERT INTO mcp_tokens" in statement:
            signing.append(statement)

    def commit(_connection) -> None:
        if signing and not there.is_set():
            there.set()
            await_only(go.wait())

    async def listing(_: httpx.Request) -> dict:
        return LISTED

    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    with firing(fire):
        _, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        event.listen(engine, "before_cursor_execute", signed)
        event.listen(engine, "commit", commit)
        try:
            async with hang_limit("both mints"):
                caller = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                await wait_parked(there, caller, "the commit")
                (mint,) = _running("provider_turn.credential_mint")
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
                waited = asyncio.wait({mint}, timeout=0.3)  # sleep-ok: the time a cleanup needs
                done, _ = await waited
                second = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                go.set()
                await asyncio.wait({mint})
                token = await second
        finally:
            event.remove(engine, "before_cursor_execute", signed)
            event.remove(engine, "commit", commit)
        assert await _live_tokens(request) - before == {token_jti(token)}
        assert done == set(), "the mint goes on until the row is there"
        await credential.finalize()
    assert await _live_tokens(request) == before


async def test_a_turn_that_ends_still_revokes_what_a_stopped_mint_could_not(
    template, monkeypatch
) -> None:
    """The turn's end stops a mint at a server that never answers, and its revocation fails.
    Its caller, whom nobody cancelled, is told of the turn's end and not of the database."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    asked = asyncio.Event()

    async def listing(_: httpx.Request) -> dict:
        asked.set()
        await asyncio.Event().wait()
        return LISTED

    with firing(fire):
        _, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        async with hang_limit("the turn's end and its caller"):
            caller = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
            await wait_parked(asked, caller, "the listing")
            with capture_logs() as logs, _unreadable(request, "-", "UPDATE mcp_tokens", only=1):
                await credential.finalize()
            with pytest.raises(ScopeViolation, match="the turn of this MCP credential ended"):
                await caller
    assert [entry for entry in logs if entry["event"] == "template_mcp.revocation_owed"] == [
        {
            "event": "template_mcp.revocation_owed",
            "error_type": "OperationalError",
            "log_level": "warning",
        }
    ]
    assert await _live_tokens(request) == before


@pytest.mark.parametrize("when", ["listed", "revoked"])
async def test_a_turn_that_ends_while_its_credential_is_checked_leaves_none(
    template, monkeypatch, when
) -> None:
    """Two calls, and the first one's credential is listed, by a server that never answers, or
    is being revoked. The turn's end stops the one and waits for the other."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    asked = asyncio.Event()

    async def listing(_: httpx.Request) -> dict:
        if when == "listed":
            asked.set()
            await asyncio.Event().wait()
        return REFUSED

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        _edge(monkeypatch, listing)
        async with hang_limit("the turn's end and both callers"):
            with _parked(request, "UPDATE mcp_tokens") as (there, go):
                first = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                await wait_parked(asked if when == "listed" else there, first, when)
                second = asyncio.create_task(credential.resolve(request.scope, reference, OWN))
                ending = asyncio.create_task(credential.finalize())
                await wait_parked(there, ending, "a revocation")
                assert not ending.done()
                go.set()
                await ending
            ended = "the turn of this MCP credential ended"
            for call, why in (
                (first, ended if when == "listed" else "invalid scoped MCP credential"),
                (second, ended),
            ):
                with pytest.raises(ScopeViolation, match=why):
                    await call
    assert hold.listed is None
    assert await _live_tokens(request) == before


@pytest.mark.parametrize("renewed", [False, True], ids=["alone", "as-the-turn-starts"])
async def test_a_credential_that_cannot_be_bound_to_its_turn_is_given_to_no_one(
    template, renewed
) -> None:
    """Checked and given while the run prepared; no turn with this origin runs. The binding may
    start before the first step of the renewal that the turn's start made, which then still
    knows its credential: it ends because it is told to, not by an error."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        await credential.resolve(request.scope, reference, OWN)
        assert (hold.listed, len(await _live_tokens(request) - before)) == (frozenset({"now"}), 1)
        if renewed:
            credential.start_turn(True)
        with (
            capture_logs() as logs,
            execution_origin(uuid4()),
            pytest.raises(ScopeViolation, match="invalid scoped MCP credential"),
        ):
            await credential.resolve(request.scope, reference, OWN)
        assert hold.listed is None
        assert await _live_tokens(request) == before
        await credential.finalize()
    assert [each for each in logs if each["event"] == "template_mcp.renewal_ended"] == []


@pytest.mark.parametrize("who", ["contained", "ordinary"])
async def test_a_renewal_that_failed_keeps_no_credential_alive(template, monkeypatch, who) -> None:
    """Whatever ends the renewal before the turn does, here a wait that is none: the turn's end
    says so in the log, raises nothing and revokes the credential."""
    request, *_ = template
    fire = None
    if who == "contained":
        request, fire = await contained(request)
    with firing(fire) if fire else nullcontext():
        if who == "contained":
            _, credential, reference = await _credential(request)
        else:
            selected, _ = await _prepared(request)
            credential = TemplateMCPCredential(request, request.scope, label=NO_CONFIRMATION_LABEL)
            credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
            reference = _connection(selected).credential_ref
        before = await _live_tokens(request)
        token = await credential.resolve(request.scope, reference, OWN)
        with monkeypatch.context() as patched:
            patched.setattr(template_mcp, "RENEW_INTERVAL_S", None)
            credential.start_turn(who == "contained")
            assert await _live_tokens(request) - before == {token_jti(token)}
        with capture_logs() as logs:
            await credential.finalize()
    assert await _live_tokens(request) == before
    ended = [each for each in logs if each["event"] == "template_mcp.renewal_ended"]
    assert ended == [
        {"event": "template_mcp.renewal_ended", "error_type": "TypeError", "log_level": "warning"}
    ]


@pytest.mark.parametrize(
    ("how", "left"),
    [("refused", {"now"}), ("narrowed", {"now"}), ("bound-again", {"now", "convert"})],
    ids=["never-given", "given-and-narrowed", "given-and-bound-again"],
)
async def test_a_refused_credential_is_out_of_use_before_it_is_revoked(
    template, monkeypatch, how, left
) -> None:
    """Its revocation fails: no other is made while it is live, whether it was given or not. A
    later mint that fails leaves the one in use; the turn's end revokes that."""
    ordinary, *_ = template
    request, fire = await contained(ordinary, tools=frozenset({"now", "convert"}))
    lists = [REFUSED, LISTED]

    async def listing(_: httpx.Request) -> dict:
        return lists.pop(0)

    with firing(fire):
        hold, credential, reference = await _credential(request)
        before = await _live_tokens(request)
        if how == "refused":
            _edge(monkeypatch, listing)
        else:
            given = token_jti(await credential.resolve(request.scope, reference, OWN))
            assert await _live_tokens(request) - before == {given}
        if how == "narrowed":
            _regrant(hold, left)
        live, told = [], []
        with (
            _unreadable(request, "mcp_tokens", "UPDATE mcp_tokens"),
            # No turn with this origin runs, so the credential can't be bound to it.
            execution_origin(uuid4()) if how == "bound-again" else nullcontext(),
        ):
            for _ in range(3):
                with pytest.raises((ScopeViolation, OperationalError)) as failed:
                    await credential.resolve(request.scope, reference, OWN)
                told.append(failed.type)
                assert hold.listed is None
                live.append(await _live_tokens(request) - before)
        (old,) = live[0]
        assert live == [{old}] * 3 and (how == "refused" or old == given)
        # What ended each mint: its own refusal, and then the revocation it begins with.
        own = OperationalError if how == "narrowed" else ScopeViolation
        assert told == [own, OperationalError, OperationalError]
        token = await credential.resolve(request.scope, reference, OWN)
        assert await _live_tokens(request) - before == {token_jti(token)} != {old}
        claims = jwt.decode(token, options={"verify_signature": False})
        run = request.admission.contained_identity
        assert claims[CONTAINED_CLAIM] == ContainedClaim.of(hold.verified.grant, run).as_dict()
        assert hold.listed == frozenset(left)
        with pytest.raises(ScopeViolation, match="no verified source binding"):
            await credential.resolve(request.scope, reference, "https://elsewhere.invalid/mcp")
        assert await _live_tokens(request) - before == {token_jti(token)}
        assert await credential.resolve(request.scope, reference, OWN) == token
        await credential.finalize()
    assert await _live_tokens(request) == before


async def test_a_private_job_without_its_owners_chat_posts_nothing(template) -> None:
    """Its fire opens that chat first, so only a caller that left it out comes here."""
    request, _, _, calls, _ = template
    request, fire = await contained(request, chat=None)
    with firing(fire):
        prepared = await bound(request)
        with pytest.raises(DirectMessageAccessRevoked) as refused:
            await sent(request, prepared)
    assert refused.value.reason == "private_job_chat_unavailable"
    assert posted(calls, "/interactions") == []


async def test_a_contained_turn_sends_exactly_its_grant(template) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    run = request.admission.contained_identity
    with firing(fire), capture_logs() as logs:
        prepared = await bound(request)
        await sent(request, prepared)
    (environment,) = posted(calls, "/environments")
    assert environment == {"sources": [], "network": "disabled"}
    assert [c for c in calls if c.method == "PUT"] == [], "no key file and no skill is placed"
    (body,) = posted(calls, "/interactions")
    (server,) = body["tools"]
    token = server.pop("headers")["Authorization"].removeprefix("Bearer ")
    assert server == {
        "type": "mcp_server",
        "name": "daimon_mcp",
        "url": OWN,
        "allowed_tools": [{"mode": "auto", "tools": ["now"]}],
    }
    claims = jwt.decode(token, options={"verify_signature": False})
    grant = request.admission.contained.granted(prepared._native_spec)
    assert claims[CONTAINED_CLAIM] == ContainedClaim.of(grant, run).as_dict()
    assert claims[CONTAINED_CLAIM]["id"] == str(run.id)
    assert "host_builtins" not in claims
    # The mint is a task of its own: without the turn's context it would bind nothing.
    assert uuid.UUID(claims["chat_session_id"])
    async with request.deps.sessionmaker() as db:
        (row,) = await contained_sessions.of_run(db, run)
    assert (row.session_id, row.kind, row.replaces) == (
        prepared.ma_session_id,
        "private_job",
        None,
    )
    assert row.surface == [("daimon_mcp", ["now"])]
    assert row.request_posted_at is not None
    (line,) = [entry for entry in logs if entry["event"] == "contained.request_passed"]
    assert line == {
        "event": "contained.request_passed",
        "log_level": "info",
        "session_id": prepared.ma_session_id,
        "kind": "private_job",
        "tools": 1,
        "surface": hashlib.sha256(b'[["daimon_mcp",["now"]]]').hexdigest(),
    }


@pytest.mark.parametrize(
    ("closed", "listed"), [({"convert"}, ["now"]), ({"now", "convert"}, [])], ids=["one", "all"]
)
async def test_a_contained_turn_with_closed_tools_is_sent(template, closed, listed) -> None:
    """The provider is still given the grant's names; what was listed is noted."""
    request, _, _, calls, _ = template
    request, fire = await contained(request, tools=frozenset({"now", "convert"}))
    for tool in closed:
        await _deny(request, tool)
    with firing(fire):
        prepared = await bound(request)
        await sent(request, prepared)
    (body,) = posted(calls, "/interactions")
    assert [(tool["name"], tool["allowed_tools"]) for tool in body["tools"]] == [
        ("daimon_mcp", [{"mode": "auto", "tools": ["convert", "now"]}])
    ]
    async with request.deps.sessionmaker() as db:
        (row,) = await contained_sessions.of_run(db, request.admission.contained_identity)
    assert row.surface == [("daimon_mcp", listed)]


async def _rows(request):
    run = request.admission.contained_identity
    async with request.deps.sessionmaker() as db:
        rows = await contained_sessions.of_run(db, run)
    return [(row.session_id, row.replaces) for row in rows]


async def test_an_empty_grant_sends_the_stand_in_and_mints_nothing(template) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request, tools=frozenset())
    with firing(fire):
        prepared = await bound(request)
        async with request.deps.sessionmaker() as db:
            before = {row.jti for row in await _tokens(db, request)}
        await sent(request, prepared)
    (body,) = posted(calls, "/interactions")
    assert body["tools"] == [STAND_IN]
    async with request.deps.sessionmaker() as db:
        assert {row.jti for row in await _tokens(db, request)} == before


@pytest.mark.parametrize("change", ["fewer", "more", "address", "empty"])
async def test_a_request_that_differs_from_the_grant_is_not_posted(template, change) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    with firing(fire):
        prepared = await bound(request)
        hold = prepared.runtime.contained.hold
        await _minted(request, prepared)
        changes = {
            "fewer": {"daimon_tools": frozenset()},
            "more": {"daimon_tools": frozenset({"now", "convert"})},
            "address": {"own_url": "https://mcp.invalid/other"},
        }
        held = hold.current()
        hold.clear()
        if change != "empty":
            hold.verified = replace(held, grant=replace(held.grant, **changes[change]))
        if change in ("fewer", "empty"):  # Nothing to sign a credential from, so none is given.
            outcome = await sent(request, prepared)
            assert "mcp_secret_unavailable" in str(outcome.state.error)
        else:  # A credential of the other grant: the check compares the request with it.
            with pytest.raises(ContainmentRefused):
                await sent(request, prepared)
    assert posted(calls, "/interactions") == []


def _connection_ref(prepared) -> str:
    (server,) = prepared._native_spec.mcp_servers
    return server.credential_ref


async def _minted(request, prepared, reference: str | None = None) -> None:
    """The turn's credential, as the driver asks for it before the request."""
    await prepared.runtime.transport_factory(
        request.admission.backend_revision, request.scope
    ).mcp_secrets(request.scope, reference or _connection_ref(prepared), OWN)


async def test_a_run_that_loses_its_authority_after_its_credential_posts_nothing(template) -> None:
    """The driver has the credential, bound to the running turn, and the check has begun."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    given: list[object] = []

    def withdraw(_connection, _cursor, statement, *_rest) -> None:
        if given or "FROM contained_sessions" not in statement or "FOR UPDATE" not in statement:
            return
        given.append(prepared.runtime.contained.hold.listed)
        await_only(_withdraw(request, fire))

    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    with firing(fire):
        prepared = await bound(request)
        assert prepared.runtime.contained.hold.listed is None, "no credential yet"
        event.listen(engine, "before_cursor_execute", withdraw)
        try:
            with pytest.raises(ContainmentRefused, match="the run's authority ended"):
                await sent(request, prepared)
        finally:
            event.remove(engine, "before_cursor_execute", withdraw)
    assert given == [frozenset({"now"})]
    assert posted(calls, "/interactions") == []


async def test_a_run_that_loses_its_authority_before_its_credential_gets_none(template) -> None:
    """The server lists the run nothing any more, so the credential fails before the check."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    with firing(fire):
        prepared = await bound(request)
        await _withdraw(request, fire)
        outcome = await sent(request, prepared)
    assert outcome.state.error is not None
    assert "mcp_secret_unavailable" in str(outcome.state.error)
    assert posted(calls, "/interactions") == []


@pytest.mark.parametrize("cause", list(UNDECIDED_CAUSES))
async def test_a_run_whose_list_could_not_be_decided_posts_nothing(
    template, switched_request, cause
) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    with firing(fire):
        prepared = await bound(request)
        async with _undecided(cause, request, fire, switched_request[5]):
            if cause == "unread-features":  # the turn's gate reads them too, and comes first
                with pytest.raises(OperationalError):
                    await sent(request, prepared)
                assert posted(calls, "/interactions") == []
                return
            outcome = await sent(request, prepared)
    assert outcome.state.error is not None
    assert "mcp_secret_unavailable" in str(outcome.state.error)
    assert posted(calls, "/interactions") == []


async def test_the_server_answers_before_the_create_does(template, source_mcp, monkeypatch) -> None:
    """The provider lists our server before it answers the create: that list, made while the
    post is out, is the one made after it."""
    request, *_ = template
    request, fire = await contained(request, tools=frozenset({"now", "convert"}))
    original, seen = httpx.MockTransport.handle_async_request, []

    async def listed(token):
        answer = await mcp_session(source_mcp, token=token, method="tools/list")
        return {tool["name"] for tool in answer["result"]["tools"]}

    async def early(self, call):
        if call.method != "POST" or not call.url.path.endswith("/interactions"):
            return await original(self, call)
        (server,) = json.loads(call.content)["tools"]
        token = server["headers"]["Authorization"].removeprefix("Bearer ")
        seen.append(await listed(token))
        called = await _call(source_mcp, token, "now")
        seen.append(called.get("isError", False))
        reply = await original(self, call)
        seen.append(await listed(token))
        return reply

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", early)
    with firing(fire):
        prepared = await bound(request)
        await sent(request, prepared)
    assert seen == [{"now", "convert"}, False, {"now", "convert"}]


async def test_a_run_without_authority_makes_no_environment(template) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    await _withdraw(request, fire)
    with firing(fire), pytest.raises(ContainmentRefused, match="authority ended"):
        await bound(request)
    assert posted(calls, "/environments") == [] and posted(calls, "/interactions") == []


@pytest.mark.parametrize("profile", sorted({*PROFILES, *runtimes.hosted_profiles()}))
async def test_every_provider_checks_a_contained_run_or_refuses_it_at_the_entrance(
    template, switched_request, profile
) -> None:
    """Where admission reads the provider's copy, and where the turn is prepared. Refused,
    nothing was asked of any provider and the slot is free."""
    ordinary, _, _, calls, _ = template
    reads = switched_request[6]
    request, fire = await contained(ordinary)
    revision = request.admission.backend_revision
    revision = (
        None
        if profile == MANAGED_AGENTS.profile_id
        else revision.model_copy(update={"profile": profile, "backend": PROFILES[profile].provider})
    )
    request = replace(request, admission=replace(request.admission, backend_revision=revision))
    calls.clear()
    reads.clear()
    with firing(fire):
        if profile == INLINE_REUSE.profile_id:
            assert await pinned(request) is not None
            prepared = await bound(request)
            assert prepared.runtime.contained.hold.run == request.admission.contained_identity
            return
        for entrance in (pinned, bound):
            with pytest.raises(AdmissionDenied) as refused:
                await entrance(request)
            assert refused.value.reason == "backend_unsupported"
            assert (calls, reads, await _rows(request)) == ([], [], [])
    assert await request.deps.state_store.get_binding(_slot(ordinary)) is None


@pytest.mark.parametrize("missing", ["contained", "contained_identity"])
async def test_half_of_a_contained_run_is_refused_at_the_entrance(
    template, switched_request, missing
) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    half = replace(request, admission=replace(request.admission, **{missing: None}))
    calls.clear()
    switched_request[6].clear()
    with firing(fire), pytest.raises(AdmissionDenied) as refused:
        await bound(half)
    assert refused.value.reason == "backend_unsupported"
    assert (calls, switched_request[6]) == ([], [])


async def test_admissions_of_two_runs_are_not_equal(template) -> None:
    """Although nothing else tells them apart, as with two fires of one job."""
    request, *_ = template
    request, _ = await contained(request)
    admission = request.admission
    run = admission.contained_identity
    assert replace(admission, contained_identity=replace(run)) == admission
    assert replace(admission, contained_identity=replace(run, id=uuid4())) != admission


async def test_a_provider_that_says_it_checks_a_kind_and_does_not_is_refused(
    template, monkeypatch
) -> None:
    """The turn was prepared by then, so it is ended too: its credential is revoked."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    profile = INLINE_REUSE.profile_id
    host = runtimes.hosted_backend(profile)
    before, minted = await _live_tokens(request), set()

    async def unchecked(selected):
        prepared = await host.prepare(selected)
        await _minted(request, prepared, _connection(selected).credential_ref)
        minted.update(await _live_tokens(request) - before)
        return replace(prepared, runtime=replace(prepared.runtime, contained=None))

    monkeypatch.setitem(runtimes._BACKENDS, profile, replace(host, prepare=unchecked))
    with firing(fire), pytest.raises(AdmissionDenied) as refused:
        await bound(request)
    assert refused.value.reason == "backend_unsupported"
    assert posted(calls, "/interactions") == []
    assert (len(minted), await _live_tokens(request)) == (1, before)


async def _gated(request):
    """`request` for an agent that needs role 71, whose owner holds it; and the roles that the
    platform answers with from now on."""
    roles = ["71"]

    async def fetch(*_args) -> Membership:
        return Membership(is_member=True, role_ids=tuple(roles))

    agent = request.admission.agent
    rule = TenantAccessPolicy(agent_rules={agent.name: AgentRule(invoker_role_ids=("71",))})
    async with request.deps.sessionmaker.begin() as db:
        await seed_access_policy(db, tenant_id=request.tenant_id, policy=rule)
    holds = Subject(
        platform_user_id="555", role_ids=("71",), verified_membership=True, membership_fresh=True
    )
    grant = replace(request.admission.grant, subject=holds)
    deps = replace(request.deps, membership_resolver=CachedMembershipResolver(fetch))
    return replace(request, deps=deps, admission=replace(request.admission, grant=grant)), roles


async def test_an_owner_who_loses_the_role_during_preparation_makes_no_environment(
    template,
) -> None:
    """Lost after every check of the admission, as the run's session is written."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    request, roles = await _gated(request)

    def lose(_connection, _cursor, statement, *_rest) -> None:
        if statement.startswith("INSERT INTO contained_sessions"):
            roles.clear()

    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", lose)
    try:
        with (
            firing(fire),
            pytest.raises((ContainmentRefused, AdmissionDenied)) as refused,
        ):
            await bound(request)
    finally:
        event.remove(engine, "before_cursor_execute", lose)
    assert roles == [] and posted(calls, "/environments") == []
    assert refused.value.reason == "private_job: check failed (AdmissionDenied)"


async def test_an_owner_who_loses_the_role_after_preparation_posts_nothing(template) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    request, roles = await _gated(request)
    with firing(fire):
        prepared = await bound(request)
        roles.clear()
        with pytest.raises((ContainmentRefused, AdmissionDenied)):
            await sent(request, prepared)
    assert posted(calls, "/interactions") == []


async def _sealed(request) -> None:
    """The room of `_gated`'s run is sealed from now on."""
    name = request.admission.agent.name
    policy = TenantAccessPolicy(
        agent_rules={name: AgentRule(invoker_role_ids=("71",))},
        channel_rules={request.admission.grant.channel_id: ChannelRule(readers="inside")},
    )
    async with request.deps.sessionmaker.begin() as db:
        await seed_access_policy(db, tenant_id=request.tenant_id, policy=policy)


@pytest.mark.parametrize("limited", [False, True])
async def test_a_run_decided_again_before_it_is_prepared_is_the_same_run(template, limited) -> None:
    """The entrance asks about the admission it is given, the provider is made from the one
    decided again. A limit that came between them is on the run; its policy is the same."""
    request, fire = await contained(template[0])
    request, _ = await _gated(request)
    if limited:
        await _sealed(request)
    with firing(fire):
        prepared = await bound(request)
    admitted, now = request.admission, prepared.admission
    assert (now == admitted) is not limited
    assert contained_pair(now, request.tenant_id, {"private_job"}) == (
        admitted.contained,
        admitted.contained_identity,
    )
    assert prepared.runtime.contained.hold.run == admitted.contained_identity
    channel = admitted.grant.channel_id
    assert now.origin_seal_ids == (frozenset({channel}) if limited else frozenset())


@pytest.mark.parametrize("when", ["preparing", "made", "prepared"])
async def test_a_limit_that_comes_while_a_run_is_prepared_stops_it(
    template, monkeypatch, when
) -> None:
    """As the provider is first asked, as the run's session is written, or before its send."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    request, _ = await _gated(request)
    before, limits = await _live_tokens(request), []
    original = httpx.MockTransport.handle_async_request

    async def limit() -> None:
        if not limits:
            limits.append(when)
            await _sealed(request)

    async def asked(self, call):
        if when == "preparing" and "/agents/" in call.url.path:
            await limit()
        return await original(self, call)

    def written(_connection, _cursor, statement, *_rest) -> None:
        if when == "made" and statement.startswith("INSERT INTO contained_sessions"):
            await_only(limit())

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", asked)
    engine = request.deps.sessionmaker.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", written)
    try:
        with firing(fire), pytest.raises(SessionBusyError) as waits:
            prepared = await bound(request)
            assert when == "prepared"
            await limit()
            await sent(request, prepared)
    finally:
        event.remove(engine, "before_cursor_execute", written)
    assert (limits, waits.value.pending_reasons) == ([when], ("seal",))
    assert posted(calls, "/interactions") == []
    assert await _live_tokens(request) == before


async def test_a_send_asks_the_platform_about_the_owner_once_for_both_gates(template) -> None:
    """The turn's gate and the request's check are one gate, with one memory. The question that
    the turn itself asks before it sends, whether its owner still may, is always asked afresh."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    request, _ = await _gated(request)
    asked = []

    async def fetch(*_args) -> Membership:
        asked.append("owner")
        return Membership(is_member=True, role_ids=("71",))

    resolver = CachedMembershipResolver(fetch)
    request = replace(request, deps=replace(request.deps, membership_resolver=resolver))
    with firing(fire):
        prepared = await bound(request)
        asked.clear()
        await sent(request, prepared)
    assert len(posted(calls, "/interactions")) == 1
    # That question, asked by the turn and again just before the request leaves. The gates go by
    # the answer that they then have.
    assert asked == ["owner", "owner"]


async def test_a_contained_run_sent_as_an_attended_turn_posts_nothing(template) -> None:
    """No fire runs it, so it is not bound to its owner's chat. That comes before the gate that
    only the unattended invocation has."""
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    with firing(fire):
        prepared = await bound(request)
        with pytest.raises(DirectMessageAccessRevoked) as refused:
            await sent(request, prepared, attended=True, origin="chat")
    assert refused.value.reason == "private_job_chat_unavailable"
    assert posted(calls, "/interactions") == []


async def test_a_conversation_another_turn_made_is_refused(template) -> None:
    request, _, _, calls, _ = template
    await bound(replace(request, external_user_id="555"))
    calls.clear()
    request, fire = await contained(request)
    with firing(fire), pytest.raises(ContainmentRefused, match="not this run's"):
        await bound(request)
    assert posted(calls, "/environments") == [] and await _rows(request) == []


async def test_the_same_run_prepared_again_replaces_its_own_session(template) -> None:
    request, _, _, calls, _ = template
    request, fire = await contained(request)
    with firing(fire):
        first = await bound(request)
        second = await bound(request)
        await sent(request, second)
    assert first.ma_session_id != second.ma_session_id
    assert await _rows(request) == [
        (first.ma_session_id, None),
        (second.ma_session_id, first.ma_session_id),
    ]
    assert len(posted(calls, "/interactions")) == 1


async def test_the_grant_is_held_only_while_its_counterpart_is_verified(template) -> None:
    request, *_ = template
    request, fire = await contained(request)
    with firing(fire):
        selected, runtime = await _prepared(request)
        connection = _connection(selected)
        transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
        assert runtime.contained.hold.current().grant.daimon_tools == frozenset({"now"})
        fresh = request.deps.turn_runtime_factory(selected)
        assert fresh.contained.hold.verified is None
        with pytest.raises(AdmissionDenied):
            await runtime.read_agent_counterpart(replace(selected, source=None))
        assert runtime.contained.hold.verified is None
        for unverified in (
            transport,
            fresh.transport_factory(request.admission.backend_revision, request.scope),
        ):
            with pytest.raises(ScopeViolation):
                await unverified.mcp_secrets(
                    request.scope, connection.credential_ref, connection.url
                )


async def test_a_source_that_changes_at_the_last_check_leaves_no_grant(
    template, switched_request
) -> None:
    """The counterpart is verified, then the source is read once more and differs."""
    request, _, _, calls, _ = template
    router, build = switched_request[5], request.deps.turn_runtime_factory
    runtimes = []

    def drifting(selected):
        runtime = build(selected)

        async def read(actual):
            counterpart = await runtime.read_agent_counterpart(actual)
            router.routes.clear()
            edited = request.admission.agent.model_copy(update={"system": "Edited meanwhile"})
            router.add_agent(edited)
            router.add_environment(request.admission.environment)
            return counterpart

        runtimes.append(runtime)
        return replace(runtime, read_agent_counterpart=read)

    request = replace(request, deps=replace(request.deps, turn_runtime_factory=drifting))
    request, fire = await contained(request)
    with firing(fire), pytest.raises(AdmissionDenied) as refused:
        await bound(request)
    assert refused.value.cause == "preparation_busy"
    (runtime,) = runtimes
    assert runtime.contained.hold.verified is None
    with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
        runtime.contained.granted()
    assert posted(calls, "/environments") == [] and posted(calls, "/interactions") == []
    assert await _rows(request) == []


async def test_a_policy_made_for_another_agent_builds_no_check(template) -> None:
    """Its grant holds no tool, so no credential would be signed that compares the agent."""
    request, *_ = template
    request, _ = await contained(request, tools=frozenset())
    assert _contained_check(request, load_gemini_deployment(request)) is not None
    policy = replace(request.admission.contained, agent_id="agent_other")
    with pytest.raises(AdmissionDenied) as refused:
        _contained_check(
            replace(request, admission=replace(request.admission, contained=policy)),
            load_gemini_deployment(request),
        )
    assert refused.value.reason == "backend_unsupported"


async def refused_before_anything_is_made(request, calls) -> None:
    """The run's preparation, whatever it is granted: no call to the provider, and of all
    credentials, the revoked ones included, only the one that source capture lists the server's
    tools with and ends itself. No turn is given that one."""
    for tools in ({"now"}, ()):
        run, fire = await contained(request, tools=frozenset(tools))
        async with run.deps.sessionmaker() as db:
            before = {row.jti for row in await _tokens(db, run)}
        calls.clear()
        with firing(fire), pytest.raises(AdmissionDenied) as refused:
            await bound(run)
        assert refused.value.reason == "backend_unsupported"
        assert calls == []
        async with run.deps.sessionmaker() as db:
            made = [row for row in await _tokens(db, run) if row.jti not in before]
        assert {row.label for row in made} <= {"source-catalogue"}
        assert [row.jti for row in made if row.revoked_at is None] == []


async def test_a_deployment_without_its_agents_own_server_serves_no_contained_run(
    template, tmp_path
) -> None:
    """It serves an ordinary turn, without that server. `test_gemini_full_source.py` has the
    deployment that brings its own credential."""
    ordinary, _, _, calls, _ = template
    manifest = tmp_path / "runtime.json"
    (row,) = json.loads(manifest.read_text())
    assert row.pop("template_capabilities") == "mcp"
    manifest.write_text(json.dumps([row]))
    await refused_before_anything_is_made(ordinary, calls)
    await sent(ordinary, await bound(ordinary), key="ordinary", attended=True, origin="chat")
    assert len(posted(calls, "/interactions")) == 1


def test_a_provider_serves_only_kinds_that_may_be_sent() -> None:
    """A provider names the kinds it builds a check for, and that check refuses a kind whose own
    rules do not say so. The two change together."""
    hosts = [runtimes.hosted_backend(profile) for profile in runtimes.hosted_profiles()]
    served = {kind for host in hosts if host is not None for kind in host.contained_kinds}
    assert served == {"private_job"}
    assert {kind for kind in served if (rules := kind_rules(kind)) and rules.dispatched} == served


async def test_a_watch_report_is_refused_by_name_until_its_own_change(template) -> None:
    """Its policy and its run match; the kind itself is what is not served yet."""
    request, *_ = template
    request, _ = await contained(request)
    selected, _ = await _prepared(request)
    admission = selected.admission
    watch = replace(
        admission,
        contained=replace(admission.contained, kind="watch_report"),
        contained_identity=replace(admission.contained_identity, kind="watch_report"),
    )
    with capture_logs() as logs, pytest.raises(AdmissionDenied) as refused:
        _contained_check(replace(selected, admission=watch), load_gemini_deployment(selected))
    assert refused.value.reason == "backend_unsupported"
    assert [entry for entry in logs if entry["event"].startswith("contained.")] == [
        {
            "event": "contained.kind_not_served",
            "log_level": "warning",
            "kind": "watch_report",
            "run_id": str(admission.contained_identity.id),
        }
    ]


@pytest.mark.parametrize("change", ["none", "kind", "account", "agent"])
async def test_a_policy_without_its_own_run_builds_no_runtime(template, change) -> None:
    request, *_ = template
    request, fire = await contained(request)
    selected, _ = await _prepared(request)
    run = request.admission.contained_identity
    other = {
        "none": None,
        "kind": replace(run, kind="watch_report"),
        "account": replace(run, account_id=fire[0]),
        "agent": replace(run, agent_id="agent_other"),
    }[change]
    changed = replace(selected, admission=replace(selected.admission, contained_identity=other))
    with pytest.raises(AdmissionDenied):
        request.deps.turn_runtime_factory(changed)


class _LostBeforeTheBinding(PostgresStateStore):
    """The real store; its worker loses the database where a binding is first written."""

    async def put_binding(self, binding, *, expected_generation):
        raise ConnectionError("lost")


@pytest.mark.parametrize("window", ["first", "replacement"])
@pytest.mark.parametrize("next_turn", ["same-run", "another-run", "ordinary"])
async def test_a_session_made_and_never_bound_is_given_to_no_other_turn(
    template, window, next_turn
) -> None:
    ordinary, _, _, calls, _ = template
    request, fire = await contained(ordinary)
    lost = replace(
        request,
        deps=replace(request.deps, state_store=_LostBeforeTheBinding(ordinary.deps.sessionmaker)),
    )
    with firing(fire):
        if window == "replacement":
            await bound(request)
        with pytest.raises(ConnectionError, match="lost"):
            await bound(lost)
    made = [session for session, _ in await _rows(request)]
    assert len(made) == (1 if window == "first" else 2)
    calls.clear()
    if next_turn == "ordinary":
        turn = replace(ordinary, external_user_id="555")
        prepared = await bound(turn)
        await sent(turn, prepared, key="next", attended=True, origin="chat")
        assert prepared.ma_session_id not in made
    elif next_turn == "same-run":
        with firing(fire):
            prepared = await bound(request)
            await sent(request, prepared)
        assert prepared.ma_session_id == made[-1], "its own create is replayed"
    else:
        other, fire = await contained(ordinary)
        with firing(fire):
            if window == "replacement":
                # The slot still holds the first run's session.
                with pytest.raises(ContainmentRefused, match="not this run's"):
                    await bound(other)
                assert await _rows(other) == []
                return
            prepared = await bound(other)
            await sent(other, prepared, key="next")
        assert await _rows(other) == [(prepared.ma_session_id, None)]
        assert prepared.ma_session_id not in made
    assert len(posted(calls, "/interactions")) == 1


async def test_an_ordinary_turn_has_no_check(template) -> None:
    request, *_ = template
    _, runtime = await _prepared(request)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    assert runtime.contained is None
    assert transport.transport.dispatch_check is None


async def test_a_contained_policy_never_runs_in_a_shared_thread(template) -> None:
    request, *_ = template
    request, _ = await contained(request)
    selected, _ = await _prepared(request)
    shared = replace(selected.admission, shared_owner=uuid.uuid4())
    with pytest.raises(AdmissionDenied):
        _contained_check(replace(selected, admission=shared), load_gemini_deployment(selected))


async def test_an_ordinary_turn_starts_its_own_conversation_after_a_contained_run(
    template,
) -> None:
    ordinary, _, _, calls, _ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        run = await bound(request)
        await sent(request, run)
    (runs_agent,) = posted(calls, "/agents")
    calls.clear()
    ordinary = replace(ordinary, external_user_id="555")
    prepared = await bound(ordinary)
    (own_agent,) = posted(calls, "/agents")
    assert own_agent["id"] != runs_agent["id"], "neither's preparation touches the other's agent"
    assert prepared.ma_session_id != run.ma_session_id
    assert (prepared.reused, prepared.continuity) == (False, ContinuityOutcome(state="continued"))
    await sent(ordinary, prepared, key="ordinary", attended=True, origin="chat")
    (body,) = posted(calls, "/interactions")
    assert "previous_interaction_id" not in body
    (text,) = body["input"]
    assert text["text"].endswith("\n\nDo the job")
    assert text["text"].count("Do the job") == 1, "no transcript of the run comes with it"
    again = await bound(ordinary)
    assert (again.ma_session_id, again.reused) == (prepared.ma_session_id, True)


class _ChangedBetweenReads(PostgresStateStore):
    """The real store; each of `meanwhile` runs once, after one more read of the slot."""

    meanwhile: tuple[Callable[[], Awaitable[None]], ...] = ()

    async def get_binding(self, slot, *, include_released=False):
        found = await super().get_binding(slot, include_released=include_released)
        if self.meanwhile:
            step, *rest = self.meanwhile
            self.meanwhile = tuple(rest)
            await step()
        return found


async def test_an_ordinary_turn_leaves_a_run_that_came_while_it_prepared(template) -> None:
    """The slot was free when the turn first looked, and holds a finished run when its host does."""
    ordinary, _, _, calls, _ = template
    request, fire = await contained(ordinary)
    ordinary = replace(ordinary, external_user_id="555")
    store, runs = _ChangedBetweenReads(ordinary.deps.sessionmaker), list[str]()

    async def run() -> None:
        with firing(fire):
            prepared = await bound(request)
            await sent(request, prepared)
        runs.append(prepared.ma_session_id)

    store.meanwhile = (run,)
    prepared = await bound(replace(ordinary, deps=replace(ordinary.deps, state_store=store)))
    assert prepared.ma_session_id not in runs and len(runs) == 1
    assert (prepared.reused, prepared.continuity) == (False, ContinuityOutcome(state="continued"))


@pytest.mark.parametrize(
    ("run", "reason"),
    [("sending", "session_active"), ("prepared-again", "binding_changed")],
)
async def test_an_ordinary_turn_never_takes_the_slot_of_a_run_that_goes_on(
    template, run, reason
) -> None:
    ordinary, _, _, calls, _ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        await bound(request)
    ordinary = replace(ordinary, external_user_id="555")
    store, slot = _ChangedBetweenReads(ordinary.deps.sessionmaker), _slot(request)

    async def nothing() -> None: ...

    async def again() -> None:
        with firing(fire):
            await bound(request)

    if run == "sending":
        await store.acquire_lease(
            slot, holder="run", turn_id="run", now=datetime.now(UTC), ttl=timedelta(minutes=1)
        )
    else:
        store.meanwhile = (nothing, again)
    racing = replace(ordinary, deps=replace(ordinary.deps, state_store=store))
    calls.clear()
    with pytest.raises(SessionBusyError) as busy:
        await bound(racing)
    assert busy.value.pending_reasons == (reason,)
    rows = await _rows(request)
    held = await request.deps.state_store.get_binding(slot)
    assert held.native_refs["session"] == rows[-1][0]
    assert len(rows) == len(posted(calls, "/environments")) + 1, "the run's own alone"


def _slot(request) -> Slot:
    return Slot(
        thread=ThreadRef(
            channel=request.admission.backend_revision.channel, thread_id=request.thread_id
        ),
        account_id=str(request.session_account_id),
    )


async def _release(request) -> None:
    store, slot = request.deps.state_store, _slot(request)
    live = await store.get_binding(slot)
    await store.put_binding(
        released_successor(live, released_at=datetime.now(UTC)),
        expected_generation=live.generation,
    )


async def test_an_ordinary_turn_never_takes_the_settings_a_run_recorded(template) -> None:
    """The run recorded the agent's skills as On; here they are Off, so the ordinary
    conversation that follows has none."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        await bound(request)
    left = await ordinary.deps.state_store.get_binding(_slot(ordinary))
    assert left.native_refs["contained"] == "1"
    place = FeaturePlace(ordinary.tenant_id, "slack", "channel", None)
    off = FeatureSnapshot(
        place, 1, {"agent_skills": ResolvedFeature("agent_skills", "off", "channel")}
    )
    ordinary = replace(
        ordinary, external_user_id="555", admission=replace(ordinary.admission, features=off)
    )
    prepared = await bound(ordinary)
    assert (prepared.reused, prepared.continuity) == (False, ContinuityOutcome(state="continued"))
    own = await ordinary.deps.state_store.get_binding(_slot(ordinary))
    assert own.native_refs["session"] == prepared.ma_session_id
    assert "contained" not in own.native_refs
    assert json.loads(own.native_refs["identity_features"]) == [["agent_skills", "off"]]


async def test_a_run_never_takes_the_settings_an_ordinary_turn_recorded(template) -> None:
    """The other direction: an ordinary conversation recorded the agent's skills as On, and is
    released while the run reads its agent. The run's own are Off."""
    ordinary, *_ = template
    place = FeaturePlace(ordinary.tenant_id, "slack", "channel", None)

    def skills(request, state):
        found = {"agent_skills": ResolvedFeature("agent_skills", state, "channel")}
        snapshot = FeatureSnapshot(place, 1, found)
        return replace(request, admission=replace(request.admission, features=snapshot))

    ordinary = skills(replace(ordinary, external_user_id="555"), "on")
    await bound(ordinary)
    build, taken, leaves = ordinary.deps.turn_runtime_factory, list[object](), False

    def releasing(selected):
        runtime = build(selected)

        async def read(actual):
            taken.append(actual.admission.recorded_identity)
            held = await ordinary.deps.state_store.get_binding(_slot(ordinary))
            if leaves and held is not None:
                await _release(ordinary)
            return await runtime.read_agent_counterpart(actual)

        return replace(runtime, read_agent_counterpart=read)

    request, fire = await contained(ordinary)
    request = skills(request, "off")
    request = replace(request, deps=replace(request.deps, turn_runtime_factory=releasing))
    with firing(fire):
        # The run's admission asks first, while the ordinary conversation is still bound.
        copy = await pinned(request)
        assert (copy is None, taken) == (False, [None] * len(taken))
        assert taken
        leaves = True
        prepared = await bound(request)
    assert taken and all(found is None for found in taken), "what shapes the run's source"
    own = await ordinary.deps.state_store.get_binding(_slot(ordinary))
    assert own.native_refs["session"] == prepared.ma_session_id
    assert json.loads(own.native_refs["identity_features"]) == [["agent_skills", "off"]]


async def test_a_turn_is_admitted_where_a_finished_run_still_holds_the_slot(template) -> None:
    """Admission reads the slot before it is left: it takes nothing from it and moves
    nothing, and the agent it verified is the one that is then prepared."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        run = await bound(request)
    ordinary = replace(ordinary, external_user_id="555")
    copy = await pinned(ordinary)
    assert copy is not None
    held = await ordinary.deps.state_store.get_binding(_slot(ordinary))
    assert held.native_refs["session"] == run.ma_session_id
    admitted = replace(ordinary.admission, backend_counterpart=copy)
    prepared = await bound(replace(ordinary, admission=admitted))
    assert prepared.ma_session_id != run.ma_session_id


async def test_a_released_contained_session_is_never_carried_over(template) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    with firing(fire):
        prepared = await bound(request)
    await _release(request)
    released = await request.deps.state_store.get_binding(_slot(request), include_released=True)
    kept = {name: released.native_refs.get(f"previous.{name}") for name in ("session", "contained")}
    assert kept == {"session": prepared.ma_session_id, "contained": "1"}
    assert await thread_predecessor(ordinary, request.deps.state_store, _slot(request)) is None


async def _creation_keys(prepared, conversation) -> set[str]:
    """The agent and the copies of skills are shared, and made under keys of their own."""
    async with prepared.runtime.journal.storage.read() as records:
        keys = {key for _, _, key in records.creations}
    return {key for key in keys if key.startswith(str(conversation))}


@pytest.mark.parametrize(
    "switched_request",
    [{**PARAMS, "keys": True, "agent_id": "agent_contained"}],
    indirect=True,
    ids=["in-a-thread-of-a-channel"],
)
async def test_an_ordinary_turn_is_prepared_and_sent_as_without_a_check(template) -> None:
    """All that a contained run changes, pinned for an ordinary turn as it was before one
    could run: its session's extension, its environment, its files, its request, and the keys
    its creations replay by."""
    ordinary, _, _, calls, _ = template
    ordinary = replace(ordinary, external_user_id="555")
    prepared = await bound(ordinary)
    await sent(ordinary, prepared, key="ordinary", attended=True, origin="chat")
    journal = prepared.runtime.journal
    async with journal.storage.read() as records:
        (stored,) = records.sessions.values()
    assert {name: held.value for name, held in stored.spec.extensions.items()} == {
        "gemini.session": {
            "binding_id": stored.session.binding.id,
            "thread": {
                "channel": {
                    "tenant_id": str(ordinary.tenant_id),
                    "platform": "slack",
                    "channel_id": "channel",
                },
                "thread_id": "thread",
            },
        }
    }
    (environment,) = posted(calls, "/environments")
    assert set(environment) == {"sources"}
    placed = [c.url.path.rpartition("/files/")[2] for c in calls if c.method == "PUT"]
    assert placed[-1] == ".daimon/", "the agent's keys file"
    (body,) = posted(calls, "/interactions")
    (text,) = body.pop("input")
    assert text["text"].endswith("\n\nDo the job")
    server = body["tools"][-1]
    assert server.pop("headers")["Authorization"].startswith("Bearer ")
    system = body.pop("system_instruction")
    lost = "mcp_tool:daimon-mcp:add_server_skill, "  # and the other tools it goes without
    assert system.startswith(
        "Authoritative source instructions\n\nUnavailable capabilities: " + lost
    )
    made_last = body.pop("environment")
    assert re.fullmatch(r"env-\d+", made_last)
    assert body == {
        "background": True,
        "store": True,
        "agent": journal.deployment.native_agent.ref.id,
        "agent_config": {"type": "antigravity", "model": "gemini-3.8-flash"},
        "tools": [
            {"type": "code_execution"},
            {"type": "google_search"},
            {
                "type": "mcp_server",
                "name": "daimon_mcp",
                "url": OWN,
                "allowed_tools": [
                    {
                        "mode": "auto",
                        "tools": [
                            "call_tool",
                            "get_long_job",
                            "memory_create",
                            "memory_delete",
                            "memory_str_replace",
                            "memory_view",
                            "search_tools",
                            "web_fetch",
                        ],
                    }
                ],
            },
        ],
    }
    # Each creation of a conversation has one key, and after a release another: a changed form
    # would make a second session where a worker that was lost had made the first.
    place = (
        f'{{"thread":{{"channel":{{"tenant_id":"{ordinary.tenant_id}","platform":"slack",'
        f'"channel_id":"channel"}},"thread_id":"thread"}},'
        f'"account_id":"{ordinary.admission.account_id}"}}'
    )
    conversation = uuid.uuid5(uuid.NAMESPACE_URL, "gemini.host:" + place)
    first = {f"{conversation}:environment", f"{conversation}:session"}
    assert await _creation_keys(prepared, conversation) == first
    await _release(ordinary)
    again = {f"{conversation}:g2:environment", f"{conversation}:g2:session"}
    assert await _creation_keys(await bound(ordinary), conversation) == first | again
