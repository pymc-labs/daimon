"""Personal decisions against committed credentials, membership and private evidence."""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from daimon.adapters.mcp.door_transport import DoorRequest, buffer_door_reply
from daimon.adapters.mcp.hub.identity import HubIdentity
from daimon.adapters.mcp.hub.personal import current_personal_login
from daimon.adapters.mcp.personal_auth import PersonalAccountVerifier
from daimon.core import door_execution, personal_access
from daimon.core.door_registration import personal_registration
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.mcp_auth import (
    mint_agent_mcp_token,
    mint_cli_mcp_token,
    mint_personal_read_key,
)
from daimon.core.mcp_rpc import INITIALIZE_BODY, PROTOCOL_VERSION
from daimon.core.signed_contents import ScanFacts
from daimon.core.stores import mcp_tokens, mux_state
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.domain import PersonalKeyOwner
from daimon.core.stores.identity import personal_key_owner
from daimon.core.stores.mux_erasure import lock_for_erasure, mark_erased
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing.ma_models import ma_agent
from daimon_door import Document, document_text
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.exc import ArgumentError, DBAPIError, DisconnectionError
from starlette.responses import Response
from structlog.testing import capture_logs

from packages.core.tests import test_personal_access as private
from packages.core.tests.discord_admission import (
    DiscordAPI,
    assert_live_queries,
    evidence_clock,
    scan_failures,
)
from packages.core.tests.stores import test_discord_signed_evidence as proof
from packages.core.tests.stores.test_discord_signed_evidence import _at, _clock
from packages.core.tests.test_config import _personal_receiver, _personal_registration_settings
from packages.core.tests.test_personal_access import pinned_identity as pinned_identity
from packages.core.tests.test_personal_execution import _try_erasure_lock
from packages.core.tests.test_signed_evidence import (
    ASKER,
    CATEGORY,
    GENERAL,
    GUILD,
    OTHER,
    SMALL,
    THREAD,
    Channel,
    _ordinary,
)
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

_SECRET = b"example-personal-decision-material-32-bytes"
_MODULE = "daimon.adapters.mcp.personal_decision"
_FAMILIES = ("key", "cli", "hub")
_PHASES = ("dispatch", "release")


def _api():
    assert importlib.util.find_spec(_MODULE) is not None, "missing personal decision"
    return importlib.import_module(_MODULE)


@pytest.fixture(autouse=True)
def evidence_time(monkeypatch, db_committing_engine):
    now = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=2)
    monkeypatch.setattr(proof, "_NOW", now)
    with evidence_clock(db_committing_engine.sync_engine, outer=5):
        yield


def _call(name="summary"):
    return DoorRequest(
        {
            "jsonrpc": "2.0",
            "id": "09",
            "method": "tools/call",
            "params": {"name": name, "arguments": {"filter": {"active": True}}},
        },
        PROTOCOL_VERSION,
    )


def _discovery(method):
    if method == "initialize":
        return DoorRequest(deepcopy(INITIALIZE_BODY), PROTOCOL_VERSION)
    body = {"jsonrpc": "2.0", "method": method}
    if method != "notifications/initialized":
        body["id"] = 9
    return DoorRequest(body, PROTOCOL_VERSION)


class Hub:
    def __init__(self, room, identity):
        self.room = room
        self.identity = identity
        self.expiry = _at(600)
        self.calls = []
        self.failure = None

    async def authenticate(self, resource, token):
        self.calls.append((resource, token))
        if self.failure is not None:
            return self.failure
        tenant = HubTenant(
            tenant_id=self.identity.tenant_id,
            account_id=self.identity.account_id,
            workspace_id=GUILD,
            workspace_name="Example",
        )
        claims = HubIdentity(platform="discord", platform_user_id=ASKER, tenants=(tenant,))
        async with self.room.sessions() as db:
            login = await current_personal_login(db, resource, claims)
        return login if login is not None else Response(status_code=403)

    def access_expiry(self, resource, token):
        assert self.calls[-1] == (resource, token)
        return self.expiry


@pytest.fixture
def build(certified_room, pinned_identity, monkeypatch):
    async def create(family="key"):
        api = _api()
        room = certified_room
        identity = pinned_identity
        request = private._request(identity)
        settings = request.settings
        discord = DiscordAPI(monkeypatch, settings, room.raw, room.sessions)
        settings.mcp.jwt_secret = SecretStr(_SECRET.decode())
        entrance = PersonalAccountVerifier(
            secret=_SECRET,
            sessionmaker=room.sessions,
            client=None,
        )
        token = "synthetic-hub-access"
        key = None
        if family == "key":
            await private._web_person(room, identity.account_id)
            async with room.sessions.begin() as writer:
                await _clock(writer, 0)
                owner = await personal_key_owner(
                    writer,
                    tenant_id=room.tenant_id,
                    account_id=identity.account_id,
                )
                assert isinstance(owner, PersonalKeyOwner)
                key = await mint_personal_read_key(writer, settings=settings, owner=owner)
                token = key.token
        elif family == "cli":
            async with room.sessions.begin() as writer:
                token = await mint_cli_mcp_token(
                    writer,
                    tenant_id=room.tenant_id,
                    account_id=identity.account_id,
                    secret=_SECRET,
                    now=_at(0),
                    ttl_days=1,
                )
        else:
            assert family == "hub"
            entrance = Hub(room, identity)

        engine = room.sessions.kw["bind"].sync_engine
        pool = engine.pool
        seen = []
        agents = list(request.agents)

        async def listing(client, *, tenant_ids, records):
            assert client is None
            assert records is room.sessions
            assert tenant_ids == (room.tenant_id,)
            assert pool.checkedout() == 1, "provider lookup held a database connection"
            seen.append(tuple(agent.id for agent in agents))
            return {room.tenant_id: list(agents)}

        async def unexpected_sleep(delay):
            pytest.fail(f"unexpected synchronization retry with delay {delay}")

        monkeypatch.setattr(api, "list_agents_by_tenants", listing)
        monkeypatch.setattr(api, "sleep", unexpected_sleep)
        options = {
            "settings": settings,
            "discord": discord.reader,
            "client": None,
            "deployment": request.deployment_default,
            "entrance": entrance,
            "token": token,
            "target": request.registration,
            "admitted": _call(),
        }

        async def decide(**changes):
            return await api.decide_personal(room.sessions, **(options | changes))

        return SimpleNamespace(
            api=api,
            room=room,
            identity=identity,
            request=request,
            options=options,
            key=key,
            engine=engine,
            pool=pool,
            seen=seen,
            agents=agents,
            decide=decide,
            discord=discord,
        )

    return create


async def _refused(case, reason, **changes):
    with pytest.raises(case.api.PersonalRefused) as refused:
        await case.decide(**changes)
    assert refused.value.reason == reason
    assert case.pool.checkedout() == 1, "the decision leaked a reserved connection"
    return refused.value


async def _previous(case, phase):
    return await case.decide() if phase == "release" else None


async def _at_barrier(case, patch, module, name, action, *, previous=None, before=False):
    reached = asyncio.Event()
    resume = asyncio.Event()
    original = getattr(module, name)

    async def hold(*args, **kwargs):
        if before:
            reached.set()
            await resume.wait()
            return await original(*args, **kwargs)
        result = await original(*args, **kwargs)
        reached.set()
        await resume.wait()
        return result

    patch.setattr(module, name, hold)
    async with asyncio.timeout(3):
        owner = asyncio.create_task(case.decide(previous=previous))
        owner.add_done_callback(lambda _: reached.set())
        try:
            await reached.wait()
            if owner.done():
                await owner
                pytest.fail(f"decision completed before {name}")
            await action(owner)
            resume.set()
            return await owner
        finally:
            resume.set()
            if not owner.done():
                owner.cancel()
                await asyncio.gather(owner, return_exceptions=True)


async def _row_conflicts(room, statement, **params):
    async with room.sessions() as writer:
        with pytest.raises(DBAPIError) as conflict:
            await writer.execute(text(statement), params)
        assert getattr(conflict.value.orig, "sqlstate", None) == "55P03"
        await writer.rollback()


@pytest.mark.parametrize("family", _FAMILIES)
async def test_personal_erasure_and_dispatch_are_ordered(build, monkeypatch, family):
    case = await build(family)
    identity = case.identity
    room = case.room
    locks = []

    def trace(connection, cursor, statement, params, context, many):
        sql = " ".join(statement.lower().split())
        if "nowait" in sql:
            return
        for table in (
            "tenants",
            "platform_principals",
            "web_people",
            "mcp_tokens",
            "accounts",
            "workspace_members",
            "workspace_member_syncs",
        ):
            if f"from {table} " in sql and ("for share" in sql or "for update" in sql):
                locks.append((table, "update" if "for update" in sql else "share"))

    async def compete(owner):
        assert not owner.done()
        assert case.pool.checkedout() == 3
        async with room.sessions() as writer:
            assert not await _try_erasure_lock(writer, identity.account_id)
            assert not await _try_erasure_lock(writer, identity.principal_id)
        if family == "key":
            await _row_conflicts(
                room,
                "SELECT id FROM web_people WHERE id=:id FOR UPDATE NOWAIT",
                id=case.key.facts.owner.person_id,
            )
        if family != "hub":
            await _row_conflicts(
                room,
                "SELECT jti FROM mcp_tokens WHERE account_id=:id FOR UPDATE NOWAIT",
                id=identity.account_id,
            )
        await _row_conflicts(
            room,
            "SELECT id FROM accounts WHERE id=:id FOR KEY SHARE NOWAIT",
            id=identity.account_id,
        )
        await _row_conflicts(
            room,
            "SELECT tenant_id FROM workspace_members "
            "WHERE tenant_id=:tenant AND platform_user_id=:user FOR UPDATE NOWAIT",
            tenant=room.tenant_id,
            user=ASKER,
        )
        await _row_conflicts(
            room,
            "SELECT tenant_id FROM workspace_member_syncs "
            "WHERE tenant_id=:tenant FOR UPDATE NOWAIT",
            tenant=room.tenant_id,
        )

    event.listen(case.engine, "before_cursor_execute", trace)
    try:
        with monkeypatch.context() as patch:
            first = await _at_barrier(
                case,
                patch,
                personal_access,
                "observe_personal_confirmation",
                compete,
                before=True,
            )
    finally:
        event.remove(case.engine, "before_cursor_execute", trace)

    expected = [("tenants", "share"), ("platform_principals", "share")]
    if family == "key":
        expected.append(("web_people", "share"))
    if family != "hub":
        expected.append(("mcp_tokens", "share"))
    expected.extend(
        [
            ("accounts", "update"),
            ("workspace_members", "share"),
            ("workspace_member_syncs", "share"),
        ]
    )
    assert locks == expected
    assert isinstance(first, case.api.PersonalDecision)
    assert isinstance(first.document, Document)
    assert first.scope.identity == identity
    assert first.reads == ("summary",)
    assert case.seen == [("agent-a",)]
    assert case.pool.checkedout() == 1
    assert case.options["token"] not in repr(first)
    if family == "hub":
        assert len(case.options["entrance"].calls) == 1
    async with room.sessions.begin() as writer:
        values = {
            "account_id": identity.account_id,
            "principal_ids": (identity.principal_id,),
        }
        await lock_for_erasure(writer, **values)
        await mark_erased(writer, **values)
    await _refused(case, "changed", previous=first)
    await _refused(case, "membership")


@pytest.mark.parametrize(
    ("method", "variant"),
    [
        pytest.param("initialize", None, id="initialize"),
        pytest.param("notifications/initialized", None, id="notifications/initialized"),
        pytest.param("ping", None, id="ping"),
        pytest.param("tools/list", None, id="tools/list"),
        pytest.param("tools/call", "omitted", id="tools/call"),
        pytest.param("tools/call", "null", id="null"),
        pytest.param("tools/call", "empty", id="empty"),
        pytest.param("tools/call", "ordered", id="ordered"),
    ],
)
async def test_personal_protocol_decisions(build, monkeypatch, method, variant):
    case = await build()
    api = case.api
    compare = Mock(wraps=api.personal_scope_covers)
    calculate = AsyncMock(wraps=personal_access.calculate_personal_evidence)
    confirm = AsyncMock(wraps=personal_access.observe_personal_confirmation)
    monkeypatch.setattr(api, "personal_scope_covers", compare)
    monkeypatch.setattr(personal_access, "calculate_personal_evidence", calculate)
    monkeypatch.setattr(personal_access, "observe_personal_confirmation", confirm)
    request = _call() if method == "tools/call" else _discovery(method)
    if method == "tools/call":
        params = request.body["params"]
        if variant == "omitted":
            del params["arguments"]
        elif variant == "ordered":
            params["arguments"] = {"z": 1, "a": {"z": "é", "a": True}}
        else:
            params["arguments"] = None if variant == "null" else {}
    elif method == "initialize":
        request.body["params"]["capabilities"] = {"roots": {"listChanged": True}}
    elif method == "ping":
        request.body["params"] = {"ignored": True}

    first = await case.decide(admitted=request)
    assert first.reads == ("summary",)
    assert (first.document is not None) is (method == "tools/call")
    assert calculate.await_count == confirm.await_count == 1
    compare.assert_not_called()
    if method == "tools/call":
        if variant == "ordered":
            encoded = b'{"z":1,"a":{"z":"\xc3\xa9","a":true}}'
        else:
            assert first.admitted.body["params"]["arguments"] == {}
            encoded = b"{}"
        prefix = (
            b'{"jsonrpc":"2.0","method":"tools/call","id":"09",'
            b'"params":{"name":"summary","arguments":'
        )
        expected = prefix + encoded + b"}}"
        assert first.body == expected
        sent = []

        def receive(post):
            sent.append(post.content)
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": "09", "result": {}})

        signer = Mock()
        signer.door_token.return_value = ("example", "signed", "digest")
        reply = await buffer_door_reply(
            first.admitted,
            first.server,
            signer,
            f"discord:{GUILD}",
            _at(0),
            first.document,
            transport=httpx.MockTransport(receive),
        )
        assert reply.status == 200
        assert sent == [prefix + encoded + b',"_meta":{"daimon/audience":"signed"}}}']
    elif method == "initialize":
        assert first.admitted.body["params"]["capabilities"] == {}
    elif method == "ping":
        assert "params" not in first.admitted.body
    else:
        assert first.admitted == request

    # Caller metadata is dropped, so it does not make the stored request a different one.
    repeated = first.admitted
    if method != "tools/list":  # A listing keeps whether it sent `params` at all.
        repeated.body["params"] = repeated.body.get("params", {}) | {"_meta": {"progressToken": 2}}
    release = await case.decide(admitted=repeated, previous=first)
    assert isinstance(release, api.PersonalRelease)
    assert release.original is first
    assert calculate.await_count == confirm.await_count == 2
    compare.assert_called_once()
    assert len(case.seen) == 2
    assert case.pool.checkedout() == 1


@pytest.mark.parametrize("fault", ["write", "person", "absent", "deny", "ask", "effect"])
async def test_personal_tool_refusal(build, fault):
    case = await build()
    name = "summary"
    expected = -32000
    if fault in ("write", "person"):
        kind = "write" if fault == "write" else "needs_a_person"
        receiver = _personal_receiver(
            "tools",
            "https://receiver.example/mcp",
            workspace=f"discord:{GUILD}",
            door={"personal_claims": True, "tools": [["summary", "read"], ["edit", kind]]},
        )
        settings = _personal_registration_settings([receiver])
        settings.mcp.jwt_secret = SecretStr(_SECRET.decode())
        settings.discord = case.options["settings"].discord
        case.options["settings"] = settings
        case.options["target"] = personal_registration(
            settings,
            platform="discord",
            workspace_id=GUILD,
            server="tools",
        )
        name = "edit"
        expected = -32003
    elif fault == "absent":
        name = "missing"
        expected = -32003
    elif fault == "effect":
        policy = ToolSafetyPolicy(effects={"tools/summary": "write"})
        case.options["settings"].tool_safety = policy
    else:
        await private._tool_rule(case.room, case.request, None, "tools/summary", fault)
    refusal = await _refused(case, "tool", admitted=_call(name))
    assert refusal.detail["id"] == "09"
    error = refusal.detail["error"]
    assert error["code"] == expected
    if expected == -32003:
        assert error["data"]["changed"] is False
        code = "not_set_up" if fault == "absent" else "change_needs_chat"
        assert error["data"]["code"] == code
    elif fault == "ask":
        assert error["message"] == "This tool needs approval. Ask in a Daimon chat."
    else:
        assert error["message"] == "You can't use this tool here."


@pytest.mark.parametrize(
    "change",
    [
        "key",
        "member",
        "agent",
        "policy",
        "attachment",
        "room",
        "thread",
        "email",
        "deny",
        "destination",
        "proof",
        "web",
    ],
)
async def test_personal_release_rechecks_identity_policy_records_and_history(
    build,
    monkeypatch,
    change,
):
    case = await build()
    room = case.room
    raw = await private._readable_parents(room)
    await room.republish(raw, _ordinary(raw))
    case.discord.load(raw)
    first = await case.decide()
    assert private._history_key(SMALL) in first.scope.history.rooms
    assert private._history_key(THREAD) in first.scope.history.open_threads
    if change == "key":
        await room.write(
            "UPDATE mcp_tokens SET revoked_at=now() WHERE jti=:jti",
            jti=case.key.facts.jti,
        )
    elif change == "member":
        await room.write(
            "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:user",
            user=ASKER,
        )
    elif change == "agent":
        agent = ma_agent(id="agent-b", name="example-agent", tenant_id=room.tenant_id)
        case.agents[:] = [agent]
    elif change == "policy":
        await private._set_spaces(
            room,
            {"north": private._member(), "other": private._member(attachments=())},
        )
    elif change == "attachment":
        await private._set_spaces(room, {"north": private._member(attachments=())})
    elif change == "room":
        changed = replace(raw, channels=tuple(c for c in raw.channels if c.id != SMALL))
        scan = ScanFacts({GENERAL: CATEGORY}, ())
        await room.republish(changed, _ordinary(changed), scan_facts=scan)
    elif change == "thread":
        changed = replace(raw, channels=tuple(c for c in raw.channels if c.id != THREAD))
        await room.republish(changed, _ordinary(changed))
    elif change == "email":
        await private._email(room, case.identity)
    elif change == "deny":
        await private._tool_rule(room, case.request, None, "tools/summary", "deny")
    elif change == "destination":
        receiver = _personal_receiver(
            "tools",
            "https://other.example/mcp",
            workspace=f"discord:{GUILD}",
        )
        settings = _personal_registration_settings([receiver])
        case.options["settings"].mcp_identity = settings.mcp_identity
    elif change == "proof":
        await room.publish(raw, _ordinary(raw))
        monkeypatch.setattr(case.api, "FACTS_WAIT_POLL_S", 30.0)
    else:
        await room.write(
            "UPDATE web_people SET status='suspended' WHERE id=:person",
            person=case.key.facts.owner.person_id,
        )
    await _refused(case, "changed", previous=first)


@pytest.mark.parametrize("family", ["cli", "hub"])
async def test_personal_release_never_adopts_a_relinked_identity(build, family):
    case = await build(family)
    first = await case.decide()
    await case.room.write(
        "UPDATE platform_principals SET id=:new WHERE id=:old",
        new=uuid4(),
        old=case.identity.principal_id,
    )
    await _refused(case, "changed", previous=first)
    assert len(case.seen) == 1, "a different principal must stop before provider access"


async def test_personal_release_refuses_a_reparented_thread(build):
    case = await build()
    raw = await private._readable_parents(case.room)
    await case.room.republish(raw, _ordinary(raw))
    case.discord.load(raw)
    first = await case.decide()
    channels = tuple(replace(c, parent_id=SMALL) if c.id == THREAD else c for c in raw.channels)
    changed = replace(raw, channels=channels)
    await case.room.republish(changed, _ordinary(changed))
    case.discord.load(changed)
    await mark_material_change(case.room.sessions, case.room.tenant_id)
    fresh = await case.decide()
    assert first.scope.history == fresh.scope.history
    assert first.scope.thread_parents != fresh.scope.thread_parents
    await _refused(case, "changed", previous=first)


async def test_personal_release_accepts_healthy_proof_renewal(build):
    case = await build()
    raw = await private._readable_parents(case.room)
    await case.room.republish(raw, _ordinary(raw))
    case.discord.load(raw)
    first = await case.decide()
    original = document_text(first.document)
    first.document.place.spaces[0].settings["added"] = True
    assert document_text(first.document) == original
    first.admitted.body["params"]["arguments"]["filter"]["active"] = False
    assert first.admitted.body["params"]["arguments"]["filter"]["active"] is True
    more = replace(raw, channels=(*raw.channels, Channel("95", 0)))
    await case.room.republish(more, _ordinary(more), confirmed=3)
    case.discord.load(more)
    await mark_material_change(case.room.sessions, case.room.tenant_id)
    fresh = await case.decide()
    assert private._history_key("95") in fresh.scope.history.rooms
    assert private._history_key("95") not in first.scope.history.rooms
    old = replace(first, deadline=0.0)
    release = await case.decide(admitted=old.admitted, previous=old)
    assert release.original is old
    assert document_text(release.original.document) == original
    assert release.deadline > asyncio.get_running_loop().time()


async def test_personal_catalogue_never_grows_or_loses_a_read(build):
    case = await build()
    listing = _discovery("tools/list")
    first = await case.decide(admitted=listing)
    assert first.reads == ("summary",)
    await private._tool_rule(case.room, case.request, None, "tools/summary", "deny")
    empty = await case.decide(admitted=listing)
    assert empty.reads == ()
    await _refused(case, "changed", admitted=first.admitted, previous=first)
    await case.room.write("DELETE FROM agent_tool_rules WHERE tenant_id=:tenant")
    release = await case.decide(admitted=empty.admitted, previous=empty)
    assert release.original is empty
    assert release.original.reads == ()


@pytest.mark.parametrize(
    "change",
    [
        "bearer",
        "expiry",
        "resource",
        "principal",
        "workspace",
        "user",
        "arguments",
        "order",
        "nested-order",
        "id",
        "method",
        "protocol",
        "deadline",
        "issuer",
    ],
)
async def test_personal_release_binding(build, monkeypatch, change):
    case = await build("hub")
    if change == "method":
        case.options["admitted"] = _discovery("tools/list")
    elif change in ("order", "nested-order"):
        case.options["admitted"].body["params"]["arguments"] = {"z": 1, "a": {"z": "é", "a": True}}
    first = await case.decide()
    hub = case.options["entrance"]
    changes = {}
    if change == "bearer":
        changes["token"] = "another-synthetic-access"
    elif change == "expiry":
        hub.expiry += timedelta(seconds=1)
    elif change == "resource":
        changes["target"] = replace(first.binding.target, hub_url="https://other.example/mcp")
    elif change in ("principal", "workspace", "user"):
        authenticate = hub.authenticate

        async def changed(resource, token):
            login = await authenticate(resource, token)
            if change == "principal":
                return replace(login, principal_id=uuid4())
            if change == "workspace":
                return replace(login, tenant=replace(login.tenant, workspace_id="99"))
            return replace(login, platform_user_id="99")

        monkeypatch.setattr(hub, "authenticate", changed)
    elif change == "arguments":
        request = first.admitted
        request.body["params"]["arguments"]["filter"]["active"] = 1
        changes["admitted"] = request
    elif change in ("order", "nested-order"):
        request = deepcopy(case.options["admitted"])
        arguments = request.body["params"]["arguments"]
        target = arguments if change == "order" else arguments["a"]
        target["z"] = target.pop("z")
        changes["admitted"] = request
    elif change == "id":
        request = first.admitted
        request.body["id"] = 9
        changes["admitted"] = request
    elif change == "method":
        changes["admitted"] = _discovery("ping")
    elif change == "protocol":
        changes["admitted"] = replace(first.admitted, protocol="2025-03-26")
    elif change == "issuer":
        changes["entrance"] = Hub(case.room, case.identity)
    else:
        first = replace(first, credential_deadline=asyncio.get_running_loop().time())
    await _refused(case, "changed", previous=first, **changes)
    assert len(case.seen) == 1
    if change in ("order", "nested-order"):
        assert len(hub.calls) == 1


@asynccontextmanager
async def _live_decision(room, request, discord, entrance, asked=None):
    """`decide_personal` over the real provider client and Discord reader."""
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

    router = MARouter()
    router.add_agent_list(*request.agents)

    def provider(http_request):
        if asked is not None:
            asked.append(http_request.url.path)
        return router.dispatch(http_request)

    async with build_fake_anthropic(provider) as client:
        yield partial(
            _api().decide_personal,
            room.sessions,
            settings=request.settings,
            discord=discord.reader,
            client=client,
            deployment=request.deployment_default,
            entrance=entrance,
            token="synthetic-hub-access",
            target=request.registration,
            admitted=_call(),
        )


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("clear", None),
        ("join", None),
        ("leave", None),
        ("role", None),
        ("asker-left", "membership"),
        ("asker-role", "connection"),
        ("relink", "membership"),
        ("coded", "unavailable"),
        ("uncoded", "unavailable"),
        ("observation-invalidated", "unavailable"),
        ("observation-expired", "unavailable"),
        ("history", "unavailable"),
        ("empty-internal", "membership"),
        ("marked-without-internal", "membership"),
        ("excluded-parent", None),
        ("excluded-thread", None),
        ("stored-admin", "membership"),
        ("manage-guild", None),
    ],
)
async def test_live_discord_private_admission(
    certified_room,
    pinned_identity,
    monkeypatch,
    case,
    reason,
):
    from daimon.core.channel_visibility import DISCORD_MANAGE_GUILD, DISCORD_VIEW_CHANNEL
    from daimon.core.scope import DeploymentDefault
    from daimon.testing.db import statements

    from packages.adapters.discord.tests.audience_fakes import rest_member
    from packages.core.tests.test_signed_evidence import BOT, NONVIEWER, TEAM

    api = _api()
    room = certified_room
    identity = pinned_identity
    request = private._request(identity)
    if case not in (
        "empty-internal",
        "marked-without-internal",
        "stored-admin",
        "manage-guild",
    ):
        excluded = {
            "excluded-parent": (GENERAL,),
            "excluded-thread": (THREAD,),
        }.get(case, ())
        await private._set_spaces(
            room,
            {"north": private._member(rooms=(SMALL,))},
            excluded_room_ids=excluded,
        )
    if case in ("empty-internal", "marked-without-internal"):
        await private._set_spaces(
            room,
            {"north": private._member(rooms=(SMALL,))},
            internal_role_ids=(),
            team_room_ids=(GENERAL,) if case == "marked-without-internal" else (),
        )
    if case in ("stored-admin", "manage-guild"):
        request = replace(request, deployment_default=DeploymentDefault())
        await room.write("UPDATE accounts SET role='admin' WHERE id=:id", id=identity.account_id)
    if case in ("observation-invalidated", "observation-expired"):
        from daimon.core.stores import discord_admission_kv

        now = _at(3)

        async def db_now(session):
            return now

        original = personal_access.observe_personal_confirmation

        async def confirm(session, *, candidate, sampled_at):
            nonlocal now
            if case == "observation-invalidated":
                await mark_material_change(room.sessions, room.tenant_id)
            else:
                now += timedelta(seconds=61)
            return await original(session, candidate=candidate, sampled_at=sampled_at)

        monkeypatch.setattr(discord_admission_kv, "database_now", db_now)
        monkeypatch.setattr(personal_access, "observe_personal_confirmation", confirm)
    discord = DiscordAPI(monkeypatch, request.settings, room.raw, room.sessions)
    if case == "manage-guild":
        discord.server.roles[int(TEAM)] |= DISCORD_MANAGE_GUILD
    engine = room.sessions.kw["bind"]
    pool = engine.sync_engine.pool
    baseline = pool.checkedout()
    changed = []

    async def member_page(http_request):
        assert pool.checkedout() == baseline
        if case == "relink":
            await room.write(
                "UPDATE platform_principals SET id=:new WHERE id=:old",
                new=uuid4(),
                old=identity.principal_id,
            )
            changed.append(True)
        if case == "coded":
            return httpx.Response(404, json={"code": 10007})
        if case == "uncoded":
            return httpx.Response(404, json={"message": "unknown"})
        return None

    discord.server.hooks["members"] = member_page
    discord.server.roles[710000000000000009] = 0
    if case == "join":
        discord.server.members.append(rest_member(750000000000000003, 710000000000000009))
    if case == "leave":
        discord.server.members.remove(discord.member(NONVIEWER))
    if case == "role":
        discord.member(NONVIEWER)["roles"] = ["710000000000000009"]
    if case == "asker-left":
        discord.server.members.remove(discord.member(identity.platform_user_id))
    if case == "asker-role":
        discord.member(identity.platform_user_id)["roles"].remove(TEAM)
    if case == "history":
        discord.channel(GENERAL)["permission_overwrites"].append(
            {"id": BOT, "type": 1, "allow": "0", "deny": str(DISCORD_VIEW_CHANNEL)}
        )
    if case == "clear":
        await room.write("DELETE FROM discord_signed_evidence WHERE tenant_id=:tenant")
        await room.write(
            "UPDATE discord_audience_state SET fresh_until=NULL WHERE tenant_id=:tenant"
        )

    async with _live_decision(room, request, discord, Hub(room, identity)) as decide:
        with statements(engine) as sql:
            if reason is None:
                decision = await decide()
                assert decision.scope.identity == identity
                assert decision.reads == ("summary",)
                assert decision.document is not None
                assert decision.scope.history.unlisted_threads == "closed"
                history = decision.scope.history
                if case == "excluded-parent":
                    assert history.rooms == ()
                    assert history.open_threads == ()
                    assert private._history_key(THREAD) in history.closed_threads
                elif case == "excluded-thread":
                    assert history.rooms == (private._history_key(GENERAL),)
                    assert history.open_threads == ()
                    assert private._history_key(THREAD) in history.closed_threads
                elif case == "manage-guild":
                    assert decision.scope.tools.agents == ("agent-a",)
                else:
                    assert history.rooms == (private._history_key(GENERAL),)
                    assert history.open_threads == (private._history_key(THREAD),)
                assert_live_queries(sql, members=True)
            else:
                with pytest.raises(api.PersonalRefused) as refused:
                    await decide()
                assert refused.value.reason == reason
    assert discord.bot_reads == 1
    assert discord.server.reads["members"] == 1
    assert changed == ([True] if case == "relink" else [])
    assert "discord_signed_evidence" not in "\n".join(sql)
    assert pool.checkedout() == baseline


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("relink", "link"),
        ("other-joined", None),
        ("own-row-gone", "membership"),
        ("own-roles", "invalid"),
    ],
)
async def test_live_discord_local_change_after_snapshot(
    certified_room, pinned_identity, monkeypatch, change, reason
):
    from daimon.core.discord_admission import LiveGuild
    from daimon.core.personal_access import ConfirmedPersonalScope

    room = certified_room
    identity = pinned_identity
    request = private._request(identity)
    discord = DiscordAPI(monkeypatch, request.settings, room.raw, room.sessions)
    live = await discord.observe()
    assert isinstance(live, LiveGuild), live
    candidate = private._candidate(await private._observe(room, replace(request, live=live)))
    assert candidate.proof is live
    assert candidate.scope.identity == identity

    if change == "relink":
        await room.write(
            "UPDATE platform_principals SET id=:new WHERE id=:old",
            new=uuid4(),
            old=identity.principal_id,
        )
    elif change == "other-joined":
        await room.write(
            "INSERT INTO workspace_members (tenant_id, platform_user_id, role_ids) "
            "VALUES (:tenant, '750000000000000003', '{}')"
        )
    elif change == "own-roles":
        await room.write(
            "UPDATE workspace_members SET role_ids='{}' "
            "WHERE tenant_id=:tenant AND platform_user_id=:asker",
            asker=identity.platform_user_id,
        )
    else:
        await room.write(
            "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:asker",
            asker=identity.platform_user_id,
        )
    async with room.outer(5) as outer:
        result = await personal_access.confirm_personal_evidence(outer, candidate=candidate)
    if reason is None:
        assert isinstance(result, ConfirmedPersonalScope), result
    else:
        assert result == reason
    assert discord.bot_reads == 1
    assert discord.server.reads["members"] == 1


async def test_live_discord_personal_requires_the_member_load_before_reading(
    certified_room, pinned_identity, monkeypatch
):
    """A person must be in the stored member list; without a loaded one, nobody is."""
    room = certified_room
    request = private._request(pinned_identity)
    discord = DiscordAPI(monkeypatch, request.settings, room.raw, room.sessions)
    await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
    asked = []
    hub = Hub(room, pinned_identity)
    async with _live_decision(room, request, discord, hub, asked) as decide:
        with pytest.raises(_api().PersonalRefused) as refused:
            await decide()
    assert refused.value.reason == "membership"
    assert asked == [] and discord.bot_reads == 0


async def test_live_discord_personal_late_scan_is_logged_once(
    certified_room, pinned_identity, monkeypatch
):
    room = certified_room
    request = private._request(pinned_identity)
    discord = DiscordAPI(monkeypatch, request.settings, room.raw, room.sessions)
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)

    class SlowHub(Hub):
        async def authenticate(self, resource, token):
            nonlocal now
            now += 1
            return await super().authenticate(resource, token)

    scans = []

    async def hang(http_request):
        nonlocal now
        now = 120.0
        scans.append(asyncio.current_task())
        await asyncio.Event().wait()

    discord.server.hooks["members"] = hang
    hub = SlowHub(room, pinned_identity)
    async with _live_decision(room, request, discord, hub) as decide:
        with capture_logs() as logs:
            with pytest.raises(_api().PersonalRefused) as refused:
                await decide()
            await asyncio.wait(scans)
    assert refused.value.reason == "unavailable"
    assert scan_failures(logs) == [("unavailable", "deadline")]


async def test_live_discord_personal_factory(
    certified_room, pinned_identity, monkeypatch, tmp_path
):
    from cryptography.fernet import Fernet
    from daimon.adapters.mcp.server import create_mcp_app
    from daimon.core.mcp_identity import encode_seed, generate_signing_key
    from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

    room = certified_room
    request = private._request(pinned_identity)
    settings = request.settings
    settings.mcp_identity.signing_key = SecretStr(encode_seed(generate_signing_key()))
    settings.defaults_root = tmp_path
    (tmp_path / "config.yaml").write_text("agent_name: example-agent\n")
    settings.hub.jwt_signing_key = SecretStr("a key used only in offline tests")
    settings.crypto.keys = [SecretStr(Fernet.generate_key().decode())]
    discord = DiscordAPI(monkeypatch, settings, room.raw, room.sessions)
    router = MARouter()
    router.add_agent_list(*request.agents)
    async with build_fake_anthropic(router.dispatch) as client:
        app = create_mcp_app(
            settings=settings,
            sessionmaker=room.sessions,
            auth=StaticTokenVerifier(tokens={}),
            anthropic=client,
        )
        decide = partial(
            app.state.decide_personal,
            entrance=Hub(room, pinned_identity),
            token="synthetic-hub-access",
            target=request.registration,
            admitted=_call(),
        )
        settings.environment.name = "staging"
        with pytest.raises(_api().PersonalRefused) as refused:
            await decide()
        assert refused.value.reason == "membership"
        assert discord.bot_reads == 0, "a lane bot reads only its configured servers"
        settings.environment.name = ""
        decision = await decide()
    assert decision.reads == ("summary",)
    assert discord.server.reads == {"guild": 2, "channels": 2, "threads": 2, "members": 1}


@pytest.mark.parametrize("result", ["release", "relink", "budget"])
async def test_personal_sync_restarts_cleanly(build, monkeypatch, result):
    case = await build("cli")
    api = case.api
    room = case.room
    first = await case.decide()
    generation = await room.publish(room.raw, room.rows)
    polls = []
    compare = Mock(wraps=api.personal_scope_covers)
    monkeypatch.setattr(api, "personal_scope_covers", compare)

    async def settle(delay):
        assert case.pool.checkedout() == 1
        assert not polls, "a synchronization retry must be bounded"
        polls.append(delay)
        if result == "relink":
            await room.write(
                "UPDATE platform_principals SET id=:new WHERE id=:old",
                new=uuid4(),
                old=case.identity.principal_id,
            )
        await room.certify(room.raw, room.rows, generation)

    monkeypatch.setattr(api, "sleep", settle)
    if result == "budget":
        monkeypatch.setattr(api, "FACTS_WAIT_POLL_S", 30.0)
        await _refused(case, "changed", previous=first)
        assert polls == []
        assert case.seen == [("agent-a",)] * 2
        compare.assert_not_called()
    elif result == "relink":
        await _refused(case, "changed", previous=first)
        assert polls == [api.FACTS_WAIT_POLL_S]
        assert case.seen == [("agent-a",)] * 2
        compare.assert_not_called()
    else:
        decision = await case.decide(previous=first)
        assert decision.original is first
        compare.assert_called_once()
        assert polls == [api.FACTS_WAIT_POLL_S]
        assert case.seen == [("agent-a",)] * 3


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("coding", "coding"),
        ("setup", "setup"),
        ("suspended", "suspended"),
        ("link", "link"),
        ("spaces", "spaces_off"),
        ("hub-url", "connection"),
        ("resource", "membership"),
        ("expiry", "invalid"),
        ("expired", "invalid"),
        ("protocol", "unavailable"),
        ("body", "unavailable"),
        ("tuple", "unavailable"),
        ("challenge", "hub"),
        ("cli-user", "membership"),
        ("document", "unavailable"),
        ("agents", "membership"),
        ("invalid", "invalid"),
    ],
)
async def test_personal_dispatch_refusal(build, monkeypatch, fault, expected):
    family = "cli" if fault == "cli-user" else "key"
    if fault in ("hub-url", "resource", "expiry", "expired", "challenge"):
        family = "hub"
    case = await build(family)
    api = case.api
    options = case.options
    room = case.room
    hub = options["entrance"]
    response = Response(status_code=401, headers={"WWW-Authenticate": "Bearer example"})
    if fault == "coding":
        agent_id = uuid4()
        async with room.sessions.begin() as writer:
            await set_owner(
                writer,
                tenant_id=room.tenant_id,
                agent_id=agent_id,
                owner_account_id=case.identity.account_id,
                source="admin_assigned",
            )
            options["token"] = await mint_agent_mcp_token(
                writer,
                tenant_id=room.tenant_id,
                account_id=case.identity.account_id,
                agent_id=agent_id,
                label="example",
                secret=_SECRET,
                now=_at(0),
                ttl_days=1,
            )
    elif fault == "setup":
        options["settings"].mcp.jwt_secret = None
    elif fault == "suspended":
        await room.write(
            "UPDATE web_people SET status='suspended' WHERE id=:id",
            id=case.key.facts.owner.person_id,
        )
    elif fault == "link":
        await room.write(
            "DELETE FROM platform_principals WHERE id=:id",
            id=case.identity.principal_id,
        )
    elif fault == "spaces":
        await room.write(
            "UPDATE feature_values SET value='off' WHERE tenant_id=:tenant AND key='spaces'"
        )
    elif fault == "hub-url":
        options["target"] = replace(options["target"], hub_url=None)
    elif fault == "resource":
        authenticate = hub.authenticate

        async def wrong_resource(resource, token):
            login = await authenticate(resource, token)
            return replace(login, resource=replace(resource, url="https://other.example/mcp"))

        monkeypatch.setattr(hub, "authenticate", wrong_resource)
    elif fault == "expiry":
        hub.expiry = datetime(2026, 1, 1)
    elif fault == "expired":
        hub.expiry = _at(5)
    elif fault == "protocol":
        options["admitted"] = replace(_call(), protocol="unsupported")
    elif fault == "body":
        options["admitted"] = DoorRequest({"jsonrpc": "2.0"}, PROTOCOL_VERSION)
    elif fault == "tuple":
        options["admitted"].body["params"]["arguments"]["items"] = (1, 2)
    elif fault == "challenge":
        hub.failure = response
    elif fault == "cli-user":
        inspect = api.inspect_account_credential

        async def wrong_user(*args, **kwargs):
            credential = await inspect(*args, **kwargs)
            return replace(credential, platform_user_id="99")

        monkeypatch.setattr(api, "inspect_account_credential", wrong_user)
    elif fault == "document":
        monkeypatch.setattr(api, "personal_read_document", lambda evidence: "invalid")
    elif fault == "agents":
        case.agents.clear()
    else:
        options["token"] = "invalid"

    refusal = await _refused(case, expected)
    if fault == "challenge":
        assert refusal.detail is response
    if fault == "hub-url":
        assert not hub.calls
    protected = ("spaces", "expired", "document", "agents")
    assert len(case.seen) == int(fault in protected)


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("key", "invalid"),
        ("cli", "invalid"),
        ("suspended", "suspended"),
        ("person", "link"),
        ("ambiguous", "link"),
        ("member", "membership"),
        ("marker", "membership"),
    ],
)
async def test_personal_credential_race(build, monkeypatch, fault, expected):
    case = await build("cli" if fault == "cli" else "key")
    room = case.room
    identity = case.identity
    listing = case.api.list_agents_by_tenants

    async def interleave(*args, **kwargs):
        agents = await listing(*args, **kwargs)
        if fault in ("key", "cli"):
            await room.write(
                "UPDATE mcp_tokens SET revoked_at=now() WHERE account_id=:account",
                account=identity.account_id,
            )
        elif fault == "suspended":
            await room.write(
                "UPDATE web_people SET status='suspended' WHERE id=:id",
                id=case.key.facts.owner.person_id,
            )
        elif fault == "person":
            await room.write(
                "DELETE FROM web_people WHERE id=:id",
                id=case.key.facts.owner.person_id,
            )
        elif fault == "ambiguous":
            await room.write(
                "INSERT INTO platform_principals "
                "(id, tenant_id, account_id, platform, external_id) "
                "VALUES (:id, :tenant, :account, 'discord', :user)",
                id=uuid4(),
                account=identity.account_id,
                user=OTHER,
            )
        elif fault == "member":
            await room.write(
                "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:user",
                user=ASKER,
            )
        else:
            await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
        return agents

    monkeypatch.setattr(case.api, "list_agents_by_tenants", interleave)
    identity_lock = AsyncMock(wraps=door_execution.lock_personal_identity)
    monkeypatch.setattr(door_execution, "lock_personal_identity", identity_lock)
    await _refused(case, expected)
    assert len(case.seen) == 1
    identity_lock.assert_not_awaited()


@pytest.mark.parametrize("family", _FAMILIES)
async def test_personal_registration_precedes_reservation(build, monkeypatch, family):
    case = await build(family)
    api = case.api
    settings = case.options["settings"]
    target = case.options["target"]
    assert target.hub_url is not None
    listing = api.list_agents_by_tenants

    async def withdraw(*args, **kwargs):
        agents = await listing(*args, **kwargs)
        settings.hub.discord_client_secret = None
        selected = personal_registration(
            settings,
            platform="discord",
            workspace_id=GUILD,
            server="tools",
        )
        assert selected == replace(target, hub_url=None)
        return agents

    reservation = Mock(side_effect=AssertionError("stale registration entered protection"))
    declaration = Mock(wraps=api.door_declaration)
    monkeypatch.setattr(api, "list_agents_by_tenants", withdraw)
    monkeypatch.setattr(api, "locked_personal_read", reservation)
    monkeypatch.setattr(api, "door_declaration", declaration)
    await _refused(case, "connection")
    declaration.assert_not_called()
    reservation.assert_not_called()
    assert len(case.seen) == 1


async def _credential_operation(case, family, field=None):
    if family == "hub":

        async def hub(locked):
            return await locked.lock_hub(_at(600))

        return hub

    options = case.options
    facts = await case.api.inspect_account_credential(
        case.room.sessions,
        settings=options["settings"],
        verifier=options["entrance"],
        token=options["token"],
    )
    assert not isinstance(facts, str)
    if family == "key":
        if field == "tenant_id":
            tenant = derive_tenant_uuid(platform="discord", workspace_id="99")
            assert tenant != facts.owner.tenant_id
            owner = facts.owner.model_copy(update={"tenant_id": tenant, "workspace_id": "99"})
            facts = replace(facts, owner=owner)
        elif field is not None:
            value = "slack" if field == "platform" else "99"
            if field.endswith("_id") and field not in ("workspace_id", "platform_user_id"):
                value = uuid4()
            owner = facts.owner.model_copy(update={field: value})
            facts = replace(facts, owner=owner)

        async def key(locked):
            return await locked.lock_key(options["settings"], options["token"], facts)

        return key

    row = facts.row
    user = facts.platform_user_id
    if field == "platform_user_id":
        user = "99"
    elif field is not None:
        row = row.model_copy(update={field: uuid4()})

    async def cli(locked):
        return await locked.lock_cli(row, facts.signed_expiry, user)

    return cli


@pytest.mark.parametrize("family", _FAMILIES)
@pytest.mark.parametrize("misuse", ["child", "repeated", "late", "retired"])
async def test_personal_credential_operation_has_one_owner(build, monkeypatch, family, misuse):
    case = await build(family)
    operate = await _credential_operation(case, family)
    room, identity = case.room, case.identity
    refused = door_execution.ExecutionRefused

    async def reject(locked):
        owned = door_execution._OwnedTransaction
        check = Mock(wraps=owned.check)
        with monkeypatch.context() as patch, pytest.raises(refused, match="^invalid$"):
            patch.setattr(owned, "check", lambda tx: check(tx))
            if misuse == "child":
                await asyncio.create_task(operate(locked))
            else:
                await operate(locked)
        if misuse in ("child", "retired"):
            check.assert_not_called()
        else:
            check.assert_called_once()

    if misuse == "retired":
        async with private._locked(room, identity) as locked:
            assert await operate(locked) > asyncio.get_running_loop().time()
            await locked.lock_identity(identity)
            async with locked.snapshot() as snapshot:
                assert await snapshot.role() is not None
        await reject(locked)
    else:
        with pytest.raises(refused, match="^invalid$"):
            async with private._locked(room, identity) as locked:
                if misuse == "late":
                    await locked.lock_identity(identity)
                elif misuse == "repeated":
                    await operate(locked)
                await reject(locked)
                with pytest.raises(refused, match="^invalid$"):
                    async with locked.snapshot():
                        pytest.fail("misuse must poison the transaction")
    assert case.pool.checkedout() == 1
    assert isinstance(await case.decide(), case.api.PersonalDecision)


@pytest.mark.parametrize(
    ("family", "field"),
    [
        ("key", "tenant_id"),
        ("key", "account_id"),
        ("key", "principal_id"),
        ("key", "platform_user_id"),
        ("key", "platform"),
        ("key", "workspace_id"),
        ("cli", "tenant_id"),
        ("cli", "account_id"),
        ("cli", "platform_user_id"),
    ],
)
async def test_personal_credential_rejects_mismatched_owner(build, family, field):
    case = await build(family)
    operate = await _credential_operation(case, family, field)
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with private._locked(case.room, case.identity) as locked:
            await operate(locked)
            pytest.fail("a credential for another identity passed the ownership guard")
    assert case.pool.checkedout() == 1


@pytest.mark.parametrize("phase", _PHASES)
async def test_personal_confirmation_observes_competing_writer(build, monkeypatch, phase):
    case = await build()
    await private._email(case.room, case.identity)
    previous = await _previous(case, phase)
    calls = []

    async def replace_email(owner):
        assert not owner.done()
        assert case.pool.checkedout() == 3
        await case.room.write(
            "UPDATE account_external_ids SET value='changed@example.test' WHERE account_id=:id",
            id=case.identity.account_id,
        )
        calls.append("committed")

    with monkeypatch.context() as patch, pytest.raises(case.api.PersonalRefused) as refused:
        await _at_barrier(
            case,
            patch,
            personal_access,
            "observe_personal_confirmation",
            replace_email,
            previous=previous,
            before=True,
        )
    assert calls == ["committed"]
    assert refused.value.reason == ("changed" if previous is not None else "unavailable")
    assert case.pool.checkedout() == 1


@pytest.mark.parametrize(
    ("phase", "stage"),
    [
        (phase, stage)
        for phase in _PHASES
        for stage in (
            "provider",
            "key",
            "cli",
            "hub",
            "identity",
            "snapshot",
            "confirmation",
            "commit",
            "sleep",
        )
        if stage != "sleep" or phase == "release"
    ],
)
async def test_personal_cancellation(build, monkeypatch, phase, stage):
    family = stage if stage in _FAMILIES else "key"
    case = await build(family)
    previous = await _previous(case, phase)
    api = case.api
    generation = None
    if stage == "sleep":
        generation = await case.room.publish(case.room.raw, case.room.rows)
    sites = {
        "provider": (api, "list_agents_by_tenants"),
        "key": (mcp_tokens, "lock_personal_key"),
        "cli": (door_execution, "lock_personal_cli_key"),
        "hub": (mux_state, "database_clock"),
        "identity": (door_execution, "lock_personal_identity"),
        "snapshot": (personal_access, "calculate_personal_evidence"),
        "confirmation": (personal_access, "observe_personal_confirmation"),
        "commit": (door_execution._ProtectedTransaction, "commit"),
        "sleep": (api, "sleep"),
    }
    module, name = sites[stage]
    cancelled = []

    async def cancel(owner):
        assert case.pool.checkedout() == (1 if stage in ("provider", "sleep") else 3)
        assert owner.cancel()
        cancelled.append(stage)

    with monkeypatch.context() as patch, pytest.raises(asyncio.CancelledError):
        await _at_barrier(
            case,
            patch,
            module,
            name,
            cancel,
            previous=previous,
            before=stage == "sleep",
        )
    assert cancelled == [stage]
    assert case.pool.checkedout() == 1
    assert len(case.seen) == (2 if previous is not None else 1)
    if generation is not None:
        await case.room.certify(case.room.raw, case.room.rows, generation)
    assert isinstance(await case.decide(), api.PersonalDecision)


@pytest.mark.parametrize("phase", _PHASES)
@pytest.mark.parametrize(
    "fault",
    ["provider", "database", "commit", "defect", "identity", "inspect", "lock", "argument"],
)
async def test_personal_failed_observation(build, monkeypatch, phase, fault):
    case = await build()
    previous = await _previous(case, phase)
    api = case.api
    calls = []
    defects = ("argument", "inspect", "lock")
    bug = ArgumentError("invalid query")

    async def failure(*args, **kwargs):
        calls.append(fault)
        if fault in defects:
            raise bug
        if fault in ("database", "identity"):
            raise DisconnectionError("database unavailable")
        if fault == "defect":
            raise RuntimeError("unexpected defect")
        raise OSError("provider unavailable")

    commit = door_execution._ProtectedTransaction.commit

    async def uncertain(transaction):
        await commit(transaction)
        calls.append("commit")
        raise OSError("commit outcome unavailable")

    with monkeypatch.context() as patch:
        if fault == "commit":
            patch.setattr(door_execution._ProtectedTransaction, "commit", uncertain)
        elif fault in ("database", "argument"):
            patch.setattr(personal_access, "observe_personal_confirmation", failure)
        elif fault == "identity":
            patch.setattr(api, "personal_identity", failure)
        elif fault == "inspect":
            patch.setattr(mcp_tokens, "read_personal_key", failure)
        elif fault == "lock":
            patch.setattr(mcp_tokens, "lock_personal_key", failure)
        else:
            patch.setattr(api, "list_agents_by_tenants", failure)
        if fault in defects:
            with pytest.raises(ArgumentError) as caught:
                await case.decide(previous=previous)
            assert caught.value is bug
        elif fault == "defect":
            with pytest.raises(RuntimeError, match="unexpected defect"):
                await case.decide(previous=previous)
        else:
            reason = "changed" if previous is not None else "unavailable"
            await _refused(case, reason, previous=previous)
    assert calls == [fault]
    assert case.pool.checkedout() == 1
    assert isinstance(await case.decide(), api.PersonalDecision)


@pytest.mark.parametrize(
    "stage",
    [
        "wait",
        "reverse",
        "nan",
        "confirm",
        "shorten",
        "before",
        "commit",
        "cleanup",
        "proof-before",
        "proof-commit",
        "proof-cleanup",
    ],
)
async def test_personal_deadline_expires_during_cleanup(build, monkeypatch, stage):
    case = await build("hub")
    api = case.api
    hub = case.options["entrance"]
    hub.expiry = _at(12)
    real_now = door_execution._credential_now
    real_clock = mux_state.database_clock
    real_confirm = personal_access.observe_personal_confirmation
    real_document = api.personal_read_document
    real_commit = door_execution._ProtectedTransaction.commit
    real_finish = door_execution._finish
    real_live = door_execution.evidence_window_live
    initial = asyncio.get_running_loop().time()
    shifted = False
    credential_expired = False
    proof_expired = False
    samples = []
    events = []

    def now():
        if stage in ("wait", "reverse", "nan"):
            if not shifted:
                return initial
            if stage == "wait":
                return initial + 7
            if stage == "reverse":
                return initial - 1
            return float("nan")
        return real_now() + (100 if credential_expired else 0)

    async def clock(db):
        nonlocal shifted
        checked = await real_clock(db)
        assert checked == _at(5)
        shifted = True
        return checked

    async def confirm(db, *, candidate, sampled_at):
        if stage in ("confirm", "shorten"):
            await _clock(db, 12 if stage == "confirm" else 10)
        value = await real_confirm(db, candidate=candidate, sampled_at=sampled_at)
        assert isinstance(value, personal_access.ConfirmedPersonalScope)
        samples.append((sampled_at, value.checked_at, value.deadline))
        return value

    def expire(at):
        nonlocal credential_expired, proof_expired
        if stage == at:
            credential_expired = True
        if stage == f"proof-{at}":
            proof_expired = True

    def document(evidence):
        value = real_document(evidence)
        expire("before")
        return value

    def live(deadline):
        return not proof_expired and real_live(deadline)

    async def commit(transaction):
        events.append("commit")
        await real_commit(transaction)
        expire("commit")

    async def finish(attempt, original=None):
        events.append("rollback" if original is not None else "dispose")
        await real_finish(attempt, original)
        expire("cleanup")

    monkeypatch.setattr(door_execution, "_credential_now", now)
    monkeypatch.setattr(mux_state, "database_clock", clock)
    monkeypatch.setattr(personal_access, "observe_personal_confirmation", confirm)
    monkeypatch.setattr(api, "personal_read_document", document)
    monkeypatch.setattr(door_execution, "evidence_window_live", live)
    monkeypatch.setattr(door_execution._ProtectedTransaction, "commit", commit)
    monkeypatch.setattr(door_execution, "_finish", finish)
    if stage == "shorten":
        decision = await case.decide()
        ((sample, checked, proof_end),) = samples
        assert checked == _at(10)
        assert decision.credential_deadline == sample + 2
        assert decision.deadline == decision.credential_deadline < proof_end
        assert events == ["commit", "dispose"]
    else:
        unavailable = stage in ("reverse", "nan") or stage.startswith("proof-")
        await _refused(case, "unavailable" if unavailable else "invalid")
        if stage in ("wait", "reverse", "nan"):
            assert samples == []
            assert events == ["rollback"]
        elif stage == "confirm":
            assert samples[0][1] == hub.expiry
            assert events == ["rollback"]
        elif stage.endswith("before"):
            assert events == ["rollback"]
        elif stage.endswith("commit"):
            assert events == ["commit", "rollback"]
        else:
            assert events == ["commit", "dispose"]
    assert case.pool.checkedout() == 1
    assert len(case.seen) == 1
