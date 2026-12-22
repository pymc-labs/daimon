"""The two company-data tools: their inputs, and what they show over the real decision."""

import asyncio
import importlib
import importlib.util
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from secrets import randbits
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.hub.identity import HubIdentityMiddleware
from daimon.adapters.mcp.personal_auth import PersonalAccountVerifier
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.door_registration import personal_registrations
from daimon.core.hub_identity import HubTenant
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_cli_mcp_token, mint_panel_mcp_token
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_rpc import INITIALIZE_BODY
from daimon.core.stores.accounts import get_account
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.tenants import get_tenant
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon_door import Door, MemorySpentIds
from fastmcp import FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import SecretStr
from structlog.testing import capture_logs

from packages.adapters.discord.tests.audience_fakes import RestServer
from packages.core.tests import test_personal_access as private
from packages.core.tests.discord_admission import DiscordAPI, scan_failures
from packages.core.tests.stores.test_discord_signed_evidence import _at
from packages.core.tests.test_config import _personal_receiver, _personal_registration_settings
from packages.core.tests.test_personal_access import pinned_identity as pinned_identity
from packages.core.tests.test_signed_evidence import ASKER, GUILD, _install, _publication
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .harness import production_identity_middleware
from .test_personal_decision import _live_decision
from .test_personal_decision import evidence_time as evidence_time

_MODULE = "daimon.adapters.mcp.tools.company_data"
_SECRET = b"example-company-data-material-32-bytes"
_SECOND = "700000000000000002"
_TOOLS = (("summary", "read"), ("hidden", "read"), ("edit", "write"))
_CONNECTION = "This company-data connection isn’t available to you."
_NOT_CHECKED = "Daimon can’t check your access right now. Try again later."
_NO_ANSWER = "The company-data server couldn’t answer. Try again later."
_SIGN_IN = "Sign in to Daimon again, or reconnect with your personal key."
_EMPTY = "You have no company-data connections available."
_OPENED = {
    "protocolVersion": "2025-11-25",
    "capabilities": {"tools": {}},
    "serverInfo": {"name": "tools", "version": "1"},
}
_CATALOGUE = {"tools": [{"name": name, "inputSchema": {}} for name, _ in _TOOLS]}


def _api():
    assert importlib.util.find_spec(_MODULE) is not None, "missing company-data tools"
    return importlib.import_module(_MODULE)


def _block(workspace, server, *, name="example", reads="summary, hidden", path="/discord"):
    return (
        f"{name} (discord:{workspace})\n{server}\nAvailable tools: {reads}\n"
        f"Connection: https://app.example{path}/mcp-identity/{workspace}/{server}"
    )


async def _unexpected(post):
    pytest.fail(f"unexpected receiver request to {post.url}")


@pytest.fixture
def company(certified_room, pinned_identity, monkeypatch):
    """Two workspaces with one person in both. `tools` and `notes` serve the first, `ledger`
    the second; `other` is registered but attached to no Space."""

    @asynccontextmanager
    async def build(*, entrance="hub", receive=_unexpected):
        room = certified_room
        key = generate_signing_key()
        settings = _personal_registration_settings(
            [
                _personal_receiver(
                    name,
                    f"https://{name}.example/mcp",
                    workspace=f"discord:{workspace}",
                    door={"personal_claims": True, "tools": [list(tool) for tool in _TOOLS]},
                )
                for name, workspace in (
                    ("tools", GUILD),
                    ("other", GUILD),
                    ("notes", GUILD),
                    ("ledger", _SECOND),
                )
            ]
        )
        settings.mcp.jwt_secret = SecretStr(_SECRET.decode())
        discord = DiscordAPI(monkeypatch, settings, room.raw, room.sessions)
        await private._set_spaces(room, {"north": private._member(attachments=("tools", "notes"))})

        raw = _publication()
        raw = replace(
            raw,
            guild_id=_SECOND,
            roles={_SECOND if role == GUILD else role: bits for role, bits in raw.roles.items()},
            members=tuple(
                replace(m, role_ids=tuple(role for role in m.role_ids if role != GUILD))
                for m in raw.members
            ),
        )
        second = await _install(room.sessions, randbits(62), raw)
        await private._set_spaces(second, {"north": private._member(attachments=("ledger",))})
        async with room.sessions.begin() as writer:
            tenant = await get_tenant(writer, second.tenant_id)
            account = await get_account(writer, second.caller.person)
            await make_platform_principal(
                writer, platform="discord", external_id=ASKER, tenant=tenant, account=account
            )
        first_server = discord.server
        discord.server = second_server = RestServer(int(_SECOND))
        discord.load(raw)
        discord.server = first_server
        discord.api.servers[_SECOND] = second_server

        request = replace(
            private._request(pinned_identity),
            settings=settings,
            agents=tuple(
                ma_agent(id=f"agent-{n}", name="example-agent", tenant_id=tenant_id)
                for n, tenant_id in enumerate((room.tenant_id, second.tenant_id))
            ),
        )
        case = SimpleNamespace(
            room=room,
            second=second,
            second_server=second_server,
            discord=discord,
            settings=settings,
            posts=[],
            asked=[],
            reader=discord.reader,
            request=request,
            token="hub-access",
            tenants=[
                HubTenant(
                    tenant_id=place.tenant_id,
                    account_id=place.caller.person,
                    workspace_id=workspace,
                    workspace_name="Name when signing in",
                )
                for place, workspace in ((room, GUILD), (second, _SECOND))
            ],
            hub_claims={"expires_at": int(_at(600).timestamp())},
        )

        async def deliver(post):
            case.posts.append(post)
            return await receive(post)

        signer = IdentitySigner(
            key,
            door_names=frozenset({"tools", "other", "notes", "ledger"}),
            doors=settings.mcp_identity.doors,
        )
        case.receiver = Door(
            "tools",
            [key.public_key()],
            workspace=f"discord:{GUILD}",
            spent=MemorySpentIds(),
            tools=_TOOLS,
        )

        async with _live_decision(room, request, discord, None) as decide:
            runtime = McpRuntime(
                session_factory=room.sessions,
                client=decide.keywords["client"],
                settings=settings,
                deployment_default=request.deployment_default,
            )

            async def decide_and_count(**values):
                case.asked.append(values["target"].registration.name)
                return await decide(**values, discord=case.reader)

            async def call(name, **arguments):
                accounts = None
                if entrance == "hub":
                    claims = encode_hub_claims(
                        platform="discord", platform_user_id=ASKER, tenants=case.tenants
                    )
                    token = {"client_id": "c", "upstream_claims": claims, **case.hub_claims}
                    auth = StaticTokenVerifier(tokens={case.token: token})
                    identity = HubIdentityMiddleware("discord")
                else:
                    auth = accounts = PersonalAccountVerifier(
                        secret=_SECRET, sessionmaker=room.sessions, client=None
                    )
                    identity = production_identity_middleware(room.sessions)
                mcp = FastMCP("company-data", auth=auth)
                mcp.add_middleware(identity)
                _api().register_company_data_tools(
                    mcp,
                    runtime,
                    decide=decide_and_count,
                    signer=signer,
                    accounts=accounts,
                    transport=httpx.MockTransport(deliver),
                )
                reply = await call_mcp_tool(
                    mcp.http_app(), token=case.token, name=name, arguments=arguments
                )
                if entrance == "key":
                    await identity.drain_audit()
                result = reply["result"]
                (content,) = result["content"]
                return content["text"], result["isError"]

            case.call = call
            yield case

    return build


async def _cli_token(case):
    async with case.room.sessions.begin() as writer:
        return await mint_cli_mcp_token(
            writer,
            tenant_id=case.room.tenant_id,
            account_id=case.room.caller.person,
            secret=_SECRET,
            now=_at(0),
            ttl_days=1,
        )


async def test_the_hub_lists_every_connection_the_person_may_read(company):
    async with company() as case:
        await private._tool_rule(
            case.room,
            case.request,
            None,
            "notes/hidden",
            "deny",
            agent="agent-0",
            url="https://app.example/mcp-identity/notes",
        )
        listed = await case.call("list_company_data")
        assert listed == (
            "\n\n".join(
                (
                    _block(GUILD, "notes", reads="summary"),
                    _block(GUILD, "tools"),
                    _block(_SECOND, "ledger"),
                )
            ),
            False,
        )
        assert case.posts == [], "a list must not contact a receiver"

        del case.tenants[1]
        case.asked.clear()
        text, failed = await case.call("list_company_data")
        assert not failed and "ledger" not in text and _SECOND not in text
        assert sorted(case.asked) == ["notes", "other", "tools"], (
            "only the workspaces of this sign-in are looked at"
        )


@pytest.mark.parametrize("fault", ["discord", "crash", "bot"])
async def test_a_failing_workspace_hides_no_other_and_is_never_an_empty_list(company, fault):
    async def fail(request):
        if fault == "discord":
            return httpx.Response(200, text="private failure")
        if fault == "bot":
            return httpx.Response(403, json={"code": 50013, "message": "private failure"})
        raise RuntimeError("private failure in ledger")

    async with company() as case:
        case.second_server.hooks["members" if fault == "bot" else "guild"] = fail
        listed = await case.call("list_company_data")
        assert listed == (
            "\n\n".join(
                (
                    _block(GUILD, "notes"),
                    _block(GUILD, "tools"),
                    "Some connections couldn’t be checked. Try again later.",
                )
            ),
            False,
        )
        del case.tenants[0]
        assert await case.call("list_company_data") == (_NOT_CHECKED, True)
        checked = await case.call("check_company_data", workspace_id=_SECOND, server="ledger")
        assert checked == (_NOT_CHECKED, True)


@pytest.mark.parametrize("denial", ["left", "archived", "relinked", "spaces"])
async def test_a_workspace_the_person_may_not_use_is_left_out(company, denial):
    async with company() as case:
        if denial == "left":
            members = case.second_server.members
            members[:] = [m for m in members if m["user"]["id"] != ASKER]
        elif denial == "archived":
            await case.second.write("UPDATE tenants SET archived_at=now() WHERE id=:tenant")
        elif denial == "relinked":
            case.tenants[1] = replace(case.tenants[1], account_id=uuid4())
        else:
            await case.second.write(
                "UPDATE feature_values SET value='off' WHERE tenant_id=:tenant AND key='spaces'"
            )
        text, failed = await case.call("list_company_data")
        assert (text, failed) == (
            f"{_block(GUILD, 'notes')}\n\n{_block(GUILD, 'tools')}",
            False,
        )
        del case.tenants[0]
        assert await case.call("list_company_data") == (_EMPTY, False)


async def _every_call_asks_for_a_sign_in(case):
    """The credential is judged first, so the answer never depends on what is registered."""
    calls = (
        ("list_company_data", {}),
        ("check_company_data", {"workspace_id": GUILD, "server": "tools"}),
        ("check_company_data", {"workspace_id": GUILD, "server": "missing"}),
    )
    for registered in (True, False):
        if not registered:
            case.settings.mcp.public_url = None
            assert personal_registrations(case.settings) == ()
        for name, arguments in calls:
            answer = await case.call(name, **arguments)
            assert answer == (_SIGN_IN, True), (registered, name, arguments)
    assert case.asked == [] and case.posts == []


async def test_a_sign_in_that_no_longer_holds_is_an_error(company):
    async with company() as case:
        case.hub_claims = {}
        await _every_call_asks_for_a_sign_in(case)


async def test_a_cli_sign_in_reaches_its_own_workspace_only(company):
    async def receive(post):
        body = json.loads(post.content)
        if "id" not in body:
            return httpx.Response(202)
        result = _OPENED if body["method"] == "initialize" else _CATALOGUE
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with company(entrance="key", receive=receive) as case:
        case.token = await _cli_token(case)
        assert await case.call("list_company_data") == (
            "\n\n".join(
                _block(GUILD, name, path="/personal/discord") for name in ("notes", "tools")
            ),
            False,
        )
        checked = await case.call("check_company_data", workspace_id=_SECOND, server="ledger")
        assert checked == (_CONNECTION, True)
        assert case.posts == []
        checked = await case.call("check_company_data", workspace_id=GUILD, server="tools")
        assert checked == ("Connected to tools in example. You can use summary, hidden.", False)


@pytest.mark.parametrize("credential", ["coding", "panel"])
async def test_no_other_credential_can_call_either_tool_directly(company, credential):
    async with company(entrance="key") as case:
        account_id = case.room.caller.person
        async with case.room.sessions.begin() as writer:
            if credential == "panel":
                case.token = await mint_panel_mcp_token(
                    writer, account_id=account_id, secret=_SECRET, now=_at(0)
                )
            else:
                agent_id = uuid4()
                await set_owner(
                    writer,
                    tenant_id=case.room.tenant_id,
                    agent_id=agent_id,
                    owner_account_id=account_id,
                    source="admin_assigned",
                )
                case.token = await mint_agent_mcp_token(
                    writer,
                    tenant_id=case.room.tenant_id,
                    account_id=account_id,
                    agent_id=agent_id,
                    label="example",
                    secret=_SECRET,
                    now=_at(0),
                    ttl_days=1,
                )
        if credential == "panel":
            await _every_call_asks_for_a_sign_in(case)
            return
        # The entrance hides unlisted tools from a coding key, before either tool runs.
        for name, arguments in (
            ("list_company_data", {}),
            ("check_company_data", {"workspace_id": GUILD, "server": "tools"}),
        ):
            assert await case.call(name, **arguments) == (f"Unknown tool: '{name}'", True)
        assert case.asked == [] and case.posts == []


async def test_a_cli_sign_in_revoked_while_listing_is_an_error(company):
    async def revoke(request):
        await case.room.write("UPDATE mcp_tokens SET revoked_at=now() WHERE tenant_id=:tenant")

    async with company(entrance="key") as case:
        case.token = await _cli_token(case)
        case.discord.server.hooks["members"] = revoke
        assert await case.call("list_company_data") == (_SIGN_IN, True)
        assert case.asked, "the sign-in was good when the list began"


async def test_a_check_opens_the_connection_once_and_calls_no_tool(company):
    async def receive(post):
        assert str(post.url) == "https://tools.example/mcp"
        body = json.loads(post.content)
        signed = await case.receiver.token(post.headers["authorization"], body["method"])
        assert signed.document_sha is None
        assert case.token not in str(post.headers) + post.content.decode()
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = _OPENED if body["method"] == "initialize" else _CATALOGUE
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with company(receive=receive) as case:
        await private._tool_rule(
            case.room,
            case.request,
            None,
            "tools/hidden",
            "deny",
            agent="agent-0",
        )
        checked = await case.call("check_company_data", workspace_id=GUILD, server="tools")
        assert checked == ("Connected to tools in example. You can use summary.", False)
        bodies = [json.loads(post.content) for post in case.posts]
        assert bodies[0] == INITIALIZE_BODY
        assert [body["method"] for body in bodies[1:]] == [
            "notifications/initialized",
            "tools/list",
        ]
        assert [post.headers["mcp-protocol-version"] for post in case.posts] == [
            "2025-06-18",
            "2025-11-25",
            "2025-11-25",
        ]
        assert case.asked == ["tools"], "access is decided once"


@pytest.mark.parametrize(
    ("stage", "answer"),
    [
        ("initialize", httpx.Response(500, text="private upstream text")),
        ("initialize", {"error": {"code": -1, "message": "private upstream text"}}),
        ("initialize", {"result": _OPENED | {"protocolVersion": "1999-01-01"}}),
        ("notifications/initialized", httpx.Response(500, text="private upstream text")),
        ("tools/list", httpx.ReadTimeout("private upstream text")),
        ("tools/list", {"result": {"tools": _CATALOGUE["tools"][1:]}}),
        (
            "tools/list",
            {"result": {"tools": [*_CATALOGUE["tools"], {"name": "drop_all", "inputSchema": {}}]}},
        ),
    ],
)
async def test_a_failed_check_says_one_thing_and_stops(company, monkeypatch, stage, answer):
    async def receive(post):
        body = json.loads(post.content)
        methods.append(body["method"])
        reply = answer if body["method"] == stage else None
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, httpx.Response):
            return reply
        if "id" not in body:
            return httpx.Response(202)
        if reply is None:
            reply = {"result": _OPENED if body["method"] == "initialize" else _CATALOGUE}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], **reply})

    methods = []
    async with company(receive=receive) as case:
        if isinstance(answer, httpx.ReadTimeout):
            # A brief database stall must not replace the receiver's timeout with
            # an admission failure.
            store = case.reader._shared._store
            clock = store._now
            loop = asyncio.get_running_loop()
            monotonic = loop.time
            elapsed = 0.0
            reads = 0

            async def delay_first_reservation(session):
                nonlocal elapsed, reads
                reads += 1
                if reads == 2:
                    elapsed += 0.5
                    await asyncio.sleep(0)
                return await clock(session)

            monkeypatch.setattr(loop, "time", lambda: monotonic() + elapsed)
            monkeypatch.setattr(store, "_now", delay_first_reservation)
        with capture_logs() as logs:
            checked = await case.call("check_company_data", workspace_id=GUILD, server="tools")
    assert checked == (_NO_ANSWER, True), scan_failures(logs)
    order = ["initialize", "notifications/initialized", "tools/list"]
    assert methods == order[: order.index(stage) + 1]
    assert [entry["server"] for entry in logs if entry["event"] == "company_data.check_failed"] == [
        "tools"
    ]


@pytest.mark.parametrize(
    ("workspace", "server"),
    [(GUILD, "missing"), (GUILD, "other"), (GUILD, "ledger"), (f"0{GUILD}", "tools"), ("", "")],
)
async def test_a_check_of_an_unavailable_connection_names_nothing(company, workspace, server):
    async with company() as case:
        checked = await case.call("check_company_data", workspace_id=workspace, server=server)
        assert checked == (_CONNECTION, True)
        assert case.posts == []


async def test_a_check_takes_only_the_exact_workspace_id_and_server_name(company):
    valid = {"workspace_id": GUILD, "server": "tools"}
    async with company() as case:
        for change in (
            {"workspace_id": "0"},
            {"workspace_id": f"T{GUILD}"},
            {"workspace_id": f"+{GUILD}"},
            {"workspace_id": f" {GUILD} "},
            {"workspace_id": GUILD.replace("7", "\N{ARABIC-INDIC DIGIT SEVEN}")},
            {"workspace_id": f"https://example.test/{GUILD}"},
            {"server": " tools "},
            {"server": "Tools"},
            {"server": "tools%2Fother"},
            {"server": "https://tools.example/mcp"},
        ):
            checked = await case.call("check_company_data", **(valid | change))
            assert checked == (_CONNECTION, True), change
        for change in ({"server": 19}, {"url": "https://tools.example/mcp"}, {"account": "user-1"}):
            _, failed = await case.call("check_company_data", **(valid | change))
            assert failed, change
        assert case.asked == [] and case.posts == []


async def test_a_check_that_outlives_its_decision_does_not_blame_the_server(company, monkeypatch):
    loop = asyncio.get_running_loop()
    clock, late = loop.time, 0

    async def receive(post):
        nonlocal late
        late = 21  # longer than any decision holds
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": _OPENED})

    async with company(receive=receive) as case:
        monkeypatch.setattr(loop, "time", lambda: clock() + late)
        checked = await case.call("check_company_data", workspace_id=GUILD, server="tools")
        assert checked == (_NOT_CHECKED, True)
        assert len(case.posts) == 1


async def test_the_servers_of_one_workspace_share_one_discord_read(company):
    class Reader:
        waiting = 0

        async def read(self, **values):
            self.waiting += 1
            if self.waiting == 3:
                together.set()
            return await case.discord.reader.read(**values)

    async def hold(request):
        async with asyncio.timeout(2):
            await together.wait()

    together = asyncio.Event()
    async with company() as case:
        del case.tenants[1]
        case.reader = Reader()
        case.discord.server.hooks["members"] = hold
        text, failed = await case.call("list_company_data")
        assert (text, failed) == (f"{_block(GUILD, 'notes')}\n\n{_block(GUILD, 'tools')}", False)
        assert sorted(case.asked) == ["notes", "other", "tools"]
        assert case.discord.bot_reads == case.discord.server.reads["members"] == 1


async def test_a_connection_with_no_readable_tool_is_unavailable(company):
    async with company() as case:
        for tool in ("summary", "hidden"):
            await private._tool_rule(
                case.room, case.request, None, f"tools/{tool}", "deny", agent="agent-0"
            )
        checked = await case.call("check_company_data", workspace_id=GUILD, server="tools")
        assert checked == (_CONNECTION, True)
        assert case.posts == [], "nothing was checked, so nothing may be sent"


async def test_company_check_input_has_only_workspace_and_server(company) -> None:
    mcp = FastMCP("company-data")
    async with company() as case:
        _api().register_company_data_tools(
            mcp, SimpleNamespace(settings=case.settings), decide=None, signer=None
        )
    tools = {tool.name: tool for tool in await mcp.list_tools()}
    assert tools.keys() == {"list_company_data", "check_company_data"}
    assert tools["list_company_data"].parameters == {
        "additionalProperties": False,
        "properties": {},
        "type": "object",
    }, "the list tool has no input"
    assert tools["check_company_data"].parameters == {
        "additionalProperties": False,
        "properties": {"workspace_id": {"type": "string"}, "server": {"type": "string"}},
        "required": ["workspace_id", "server"],
        "type": "object",
    }, "the client must supply just the workspace ID and server name"
