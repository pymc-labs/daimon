"""Agent chat answers an agent on Claude and one on another provider alike.

One scripted conversation runs on a Claude fake and on a self-hosted fake: a start returns
the same keys and charges a caller with no person on neither, and a follow-up is refused in
the same words when the conversation is archived, its channel was sealed since it started,
or its agent changed, its isolation mark included. One isolation rule holds on both: a
bundle needs an isolated agent, refused in the same words otherwise, and only a
conversation started with one runs isolated. Source checks stay only for what a run here cannot show: the pin and
balance gate each tool passes before it picks a backend.
"""

import ast
import datetime as dt
import uuid
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import agent_chat
from daimon.core import agent_chat_turns as chats
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.agent_chat_turns import conversation_of
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_AGENT_CHAT,
    MA_METADATA_KEY_ISOLATED,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Role
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.admission import Admission
from daimon.core.turn.state import TurnState
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent, ma_agent_payload, ma_environment
from fastmcp.exceptions import ToolError
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    send_events_response,
)
from mux.testing.drivers.anthropic.ma_models import EMPTY_CLOUD_CONFIG, ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SOURCE = Path(agent_chat.__file__)
_CLAUDE, _CHAT, _ENV_ID, _SESSION = "ag_claude", "ag_chat", "env_parity", "ses_parity"


@dataclass
class _World:
    runtime: McpRuntime
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    admissions: list[Admission]
    archived_at: dt.datetime | None = None
    created: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    sends: list[str] = field(default_factory=list[str])
    #: Each agent's versions, oldest first: a read without a version gets the last one.
    versions: dict[str, list[BetaManagedAgentsAgent]] = field(
        default_factory=dict[str, list[BetaManagedAgentsAgent]]
    )

    def auth(self, agent: str, *, person: str | None = "ann", channel: str | None = None):
        return AuthIdentity(
            account_id=self.account_id,
            tenant_id=self.tenant_id,
            role=Role.USER,
            agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=agent),
            platform="slack" if person else None,
            platform_user_id=person,
            bound_channel_id=channel,
            audience_mode="off",
        )

    async def start(self, agent: str, auth: AuthIdentity) -> dict[str, str]:
        started = await agent_chat._start_turn_impl(self.runtime, auth, "hi")  # pyright: ignore[reportPrivateUsage]
        assert self.runtime.agent_chats is not None, "the world installs an engine"
        await self.runtime.agent_chats.wait()
        return started

    async def refusal(self, auth: AuthIdentity, handle: str) -> str:
        with pytest.raises(ToolError) as refused:
            await agent_chat._continue_turn_impl(self.runtime, auth, handle, "again")  # pyright: ignore[reportPrivateUsage]
        return str(refused.value)


async def _move(db_session_factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> None:
    """Keep the `_CLAUDE` agent on the self-hosted harness from now on."""
    async with db_session_factory.begin() as db:
        await agent_backends.put_revision(
            db,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_CLAUDE),
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="claude",
            preview_digest="d",
        )


@pytest.fixture
async def world(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> _World:
    """`_CLAUDE` on a Claude fake and `_CHAT` on a self-hosted fake, in one team."""
    async with db_session_factory.begin() as db:
        account = await make_account(db)
        await agent_backends.put_revision(
            db,
            tenant_id=account.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=account.tenant_id, ma_agent_id=_CHAT),
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="d",
        )
    tenant = account.tenant_id
    agents = {_CLAUDE: "claude", _CHAT: "helper"}
    chat_agent = ma_agent(id=_CHAT, tenant_id=tenant, name="helper")
    revision = ConfigRevision.create(
        ChannelRef(tenant_id="t", platform="slack", channel_id="c"),
        1,
        resolve_default(
            BackendConfig.model_validate(
                {"backend": "selfhosted", "profile": "selfhosted.loop", "model": "m"}
            )
        ),
    )
    first = Admission(
        account_id=account.id,
        agent=chat_agent,
        environment=ma_environment(),
        config=ResolvedConfig(agent_name="helper", environment_name="default"),
        backend_revision=revision,
        backend_revision_origin="agent",
    )
    settings = MagicMock()
    settings.tool_safety = OPEN_TOOL_SAFETY
    settings.features = {}
    settings.mcp.public_url = None
    settings.mcp.jwt_secret = None
    settings.github.fallback_pat = None
    router = MARouter()
    w = _World(
        runtime=cast(McpRuntime, None),
        tenant_id=tenant,
        account_id=account.id,
        admissions=[first],
    )
    w.versions = {i: [ma_agent(id=i, tenant_id=tenant, name=n)] for i, n in agents.items()}

    def agent(request: httpx.Request, match: Any) -> httpx.Response:
        versions = w.versions[match.group(1)]
        version = request.url.params.get("version")
        chosen = versions[-1] if version is None else versions[int(version) - 1]
        return httpx.Response(200, json=chosen.model_dump(mode="json"))

    router.add("GET", r"/v1/agents/([^/]+)", agent)
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=i, name=n, tenant_id=tenant) for i, n in agents.items()]
        ),
    )
    env = {
        "id": _ENV_ID,
        "type": "environment",
        "name": "default",
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {"daimon_tenant": str(tenant), "daimon_name": "default"},
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([env]))
    router.add("GET", r"/v1/sessions", lambda _r, _m: list_response([]))

    def session(**fields: Any) -> Any:
        return ma_session(
            id=_SESSION,
            agent_id=_CLAUDE,
            environment_id=_ENV_ID,
            metadata={MA_METADATA_KEY_AGENT_CHAT: "true", MA_METADATA_KEY_ACCOUNT: str(account.id)},
            **fields,
        )

    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200, json=session(archived_at=w.archived_at).model_dump(mode="json")
        ),
    )

    def send(_r: httpx.Request, _m: Any) -> httpx.Response:
        w.sends.append("sent")
        return send_events_response(
            data=[
                {
                    "id": "sevt_parity",
                    "type": "user.message",
                    "content": [{"type": "text", "text": "hi"}],
                    "processed_at": "2026-12-18T00:00:00Z",
                }
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", send)

    async def create(*_a: Any, **kwargs: Any) -> Any:
        w.created.append(kwargs)
        return session(status="running")

    async def admit(_deps: Any, **_: Any) -> Admission:
        return w.admissions[-1]

    class Costs:
        def turn_debit(self, totals: Any, *, markup: Any, show: Any) -> float:
            return 0.0

    async def drive(_deps: Any, request: Any) -> TurnState:
        await request.on_session("session-1")
        return TurnState()

    monkeypatch.setattr(agent_chat, "create_session", create)
    monkeypatch.setattr(chats, "admit", admit)
    monkeypatch.setattr(chats, "LATE_TURN_COSTS", Costs())
    deps = SimpleNamespace(
        sessionmaker=db_session_factory, markup=Decimal(1), state_store=None, openai_project=None
    )
    w.runtime = McpRuntime(
        session_factory=db_session_factory,
        client=build_fake_anthropic(router.dispatch),  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        deployment_default=DeploymentDefault(environment_name="default"),
    )
    object.__setattr__(w.runtime, "agent_chats", chats.AgentChats(cast(Any, deps), drive=drive))
    return w


@pytest.mark.parametrize("person", ["ann", None], ids=["member", "no-person"])
async def test_a_start_returns_one_shape_and_one_exemption_on_both_backends(
    world: _World, person: str | None
) -> None:
    claude = await world.start(_CLAUDE, world.auth(_CLAUDE, person=person))
    chat = await world.start(_CHAT, world.auth(_CHAT, person=person))
    assert chat["handle"].startswith("chat_"), "the other agent answers in a conversation"
    assert set(claude) == set(chat), "one result shape on both backends"
    engine = world.runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    row = await engine.get(world.tenant_id, conversation_of(chat["handle"]) or uuid.uuid4())
    assert row is not None, "the conversation is kept"
    (created,) = world.created
    assert row.billing_exempt == created["billing_exempt"], "one exemption on both backends"
    assert (row.billing_exempt is None) is (person is not None), "only a person pays"


_REFUSALS = {
    "archived": "This conversation is archived.",
    "sealed since start": agent_chat._SEALED_SINCE_START_MSG,  # pyright: ignore[reportPrivateUsage]
    "agent changed": agent_chat._AGENT_CHANGED_MSG,  # pyright: ignore[reportPrivateUsage]
}


@pytest.mark.parametrize("why", list(_REFUSALS))
async def test_a_follow_up_is_refused_in_the_same_words_on_both_backends(
    world: _World, db_session_factory: async_sessionmaker[AsyncSession], why: str
) -> None:
    channel = "C1" if why == "sealed since start" else None
    claude_auth = world.auth(_CLAUDE, channel=channel)
    chat_auth = world.auth(_CHAT, channel=channel)
    handle = (await world.start(_CHAT, chat_auth))["handle"]
    if why == "archived":
        world.archived_at = dt.datetime(2026, 12, 18, tzinfo=dt.UTC)
        await agent_chat._archive_my_session_impl(world.runtime, chat_auth, handle)  # pyright: ignore[reportPrivateUsage]
    elif why == "sealed since start":
        async with db_session_factory.begin() as db:
            await set_access_policy(
                db,
                tenant_id=world.tenant_id,
                policy=TenantAccessPolicy(channel_rules={"C1": ChannelRule(readers="inside")}),
            )
    else:
        await _move(db_session_factory, world.tenant_id)
        moved = world.admissions[0].agent.model_copy(update={"version": 2})
        world.admissions.append(replace(world.admissions[0], agent=moved))
    world.sends.clear()
    claude = await world.refusal(claude_auth, _SESSION)
    chat = await world.refusal(chat_auth, handle)
    assert claude == chat == _REFUSALS[why], f"a follow-up {why} is refused in one text"
    assert world.sends == [], "nothing is sent to a refused Claude session"


def _names(node: ast.AST) -> set[str]:
    return {n.id for n in ast.walk(node) if isinstance(n, ast.Name)}


@pytest.mark.parametrize("tool", ["start_turn", "continue_turn", "ask"])
def test_pins_and_balance_gate_both_backends_before_the_dispatch(tool: str) -> None:
    # The gate sits in the registered tool, ahead of the backend choice, which the
    # tool bodies run here start past; so the source is what shows it.
    (register,) = [
        node
        for node in ast.walk(ast.parse(SOURCE.read_text()))
        if isinstance(node, ast.FunctionDef) and node.name == "register_agent_chat_tools"
    ]
    (body,) = [
        node
        for node in ast.walk(register)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == tool
    ]
    assert "_check_admission" in _names(body), f"{tool} skips the pin and balance gate"


def _marked(
    agent: BetaManagedAgentsAgent, *, isolated: bool, version: int
) -> BetaManagedAgentsAgent:
    """`agent` at `version`, with its isolation mark set or not."""
    metadata = {k: v for k, v in agent.metadata.items() if k != MA_METADATA_KEY_ISOLATED}
    if isolated:
        metadata[MA_METADATA_KEY_ISOLATED] = "true"
    return agent.model_copy(update={"metadata": metadata, "version": version})


@pytest.mark.parametrize("isolated", [True, False], ids=["mark set", "mark removed"])
async def test_a_follow_up_after_the_isolation_mark_changed_is_refused_as_agent_changed(
    world: _World, isolated: bool
) -> None:
    # Each conversation started on version 1; setting or removing the mark saved version 2.
    for ma_id, versions in world.versions.items():
        world.versions[ma_id] = [
            _marked(versions[0], isolated=not isolated, version=1),
            _marked(versions[0], isolated=isolated, version=2),
        ]
    first = world.admissions[0]
    world.admissions[0] = replace(
        first, agent=_marked(first.agent, isolated=not isolated, version=1)
    )
    handle = (await world.start(_CHAT, world.auth(_CHAT)))["handle"]
    world.admissions.append(
        replace(first, agent=_marked(first.agent, isolated=isolated, version=2))
    )
    world.sends.clear()
    claude = await world.refusal(world.auth(_CLAUDE), _SESSION)
    chat = await world.refusal(world.auth(_CHAT), handle)
    assert claude == chat == _REFUSALS["agent changed"], "a changed mark ends the conversation"
    assert world.sends == [], "nothing is sent to a refused Claude session"


async def test_a_bundle_for_an_agent_not_isolated_is_refused_in_the_same_words_on_both_backends(
    world: _World,
) -> None:
    refusals: list[str] = []
    for ma_id in (_CLAUDE, _CHAT):
        with pytest.raises(ToolError) as refused:
            await agent_chat._start_turn_impl(world.runtime, world.auth(ma_id), "hi", "a-handle")  # pyright: ignore[reportPrivateUsage]
        refusals.append(str(refused.value))
    assert refusals == ["bundle requires an isolated agent"] * 2, "one refusal on both"
    assert world.created == [], "no Claude session is opened"
