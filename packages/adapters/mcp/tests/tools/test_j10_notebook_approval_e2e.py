"""J10: with "Ask before publishing notebooks" on, one request to publish a notebook asks the
person once on a card in their Discord thread, and the approved call runs once from the wake.

Real here: Postgres; Daimon's MCP server in process, with the real notebook and `publish`
tools behind the production search proxy, the identity middleware's dispatch and the stored
card gate; the card's post through discord.py's own REST client; each press through
discord.py's own interaction parsing and the real Discord button handler, with its wake queue
and its bell; and the wake's prefix, which mints the one-call credential and runs the call
through the server. Discord is faked at its HTTP transport only (the parity driver's stub,
`DiscordDriver`), and no Daimon code is faked. The test plays the provider: no model runs.
Each leg calls the server with the credential its provider's chat turn carries: Managed
Agents' has a card of its own (`no_confirmation_surface` off), OpenAI's and Gemini's have none.
The person's turn is recorded live and watched, as a chat turn records it. No notebook host
runs: minting an upload link calls none, and the upload is the agent's.

The journeys job runs this file on its `mux` and `stop` legs. The server's settings take the
leg's backend switches (`turn_leg()`). The card, the press and the wake read neither switch,
so on `stop` every leg, Managed Agents included, gives what it gives on `mux`.

CI does not prove, and the by-hand run must: a real provider turn sending the credential; the
model's reply after the upload; that each native session create sends its builder's tools
unchanged.

A read-only publish's journal row is written to the data store's journal in `public`, under the
workspace copied there for the test and removed after it (`_store`).

Time: about 10 seconds for the file's 14 tests on one worker (each worker sets up its own
database). No test takes over 5 seconds: the first test's setup takes about 3 seconds,
because it builds the database; each call takes under half a second. No test waits out an
interval: the bell is read, never waited for.
"""

from __future__ import annotations

import asyncio
import base64
import datetime as dt
import importlib
import importlib.util
import json
import os
import sys
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, Protocol

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools import notebook_undo
from daimon.adapters.mcp.tools.demo_workspace import register_demo_workspace_tools
from daimon.adapters.mcp.tools.notebook import (
    EDITABLE_NOTE,
    NOT_PREPARED,
    UNDO_NOTE,
    register_notebook_tools,
)
from daimon.adapters.mcp.tools.publish import register_publish_tools
from daimon.core import host_calls
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    NotebookSettings,
    Settings,
)
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.presentation import NOTEBOOK_AFTER
from daimon.core.described.table import TABLE
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.notebooks import take_down
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import host_call_cards
from daimon.core.stores.domain import Role
from daimon.core.stores.host_call_cards import HostCallCardRow, list_cards
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.turn_leg import turn_leg
from fastmcp import Client, FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mcp.types import CallToolRequestParams
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from ..harness import auth_identity

Leg = Literal["managed_agents", "openai", "gemini"]
LEGS = [pytest.param("managed_agents"), pytest.param("openai"), pytest.param("gemini")]

FEATURE = "notebook_approval"
SECRET = "j" * 32
URL = "https://mcp.example.com/mcp"
GUILD = "4500000000000001"
CHANNEL = "4500000000000002"
THREAD = "4500000000000003"
PERSON = "4500000000000004"
MEMBER = "4500000000000005"
MA_AGENT = "agent_researcher"
PUBLISH: dict[str, Any] = {"what": "notebook", "slug": "q3-forecast"}
NOTEBOOK_CARD = (
    'Publish notebook "q3-forecast"?',
    (
        "Anyone with the link can open it.",
        "Notebook: q3-forecast",
        "Link expires: in 1 day",
        "Editable: No",
    ),
)
APPROVED = "✅ Approved. It runs in a moment."
DENIED = "🛡️ Denied. Nothing ran."
WAITING = host_calls.waiting_text("the person who asked")
NOTHING_PUBLISHED = (
    "Nothing was published, so there is no link. Ask me again to publish it, "
    "and approve the new card."
)
NOTEBOOK_TOOLS = ["publish", "create_notebook_upload_url"]
#: What a person must never read on the card: a tool's name, or a block of settings.
CODE_WORDS = ("publish(", "create_notebook_upload_url", "create_attachment_upload_url", "slug")


class CapturedCard(Protocol):
    """A card as the channel shows it (`tests/parity/drivers/cards.py`)."""

    @property
    def headline(self) -> str: ...
    @property
    def facts(self) -> tuple[str, ...]: ...
    @property
    def button_labels(self) -> tuple[str, ...]: ...
    @property
    def footer(self) -> str | None: ...


class DiscordDriver(Protocol):
    """What the journey uses of the parity suite's `DiscordDriver`."""

    @property
    def wake_bell(self) -> WakeBell: ...
    def serve_call_cards(
        self, *, guild_id: str, channel_id: str, user_id: str
    ) -> AbstractContextManager[None]: ...
    async def press_call_card(
        self,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        card_id: uuid.UUID,
        action: host_calls.CallAction,
        user_id: str,
    ) -> CapturedCard: ...
    def captured_cards(self) -> Sequence[CapturedCard]: ...


def _discord_driver() -> DiscordDriver:
    """A new `DiscordDriver`, loaded from the parity suite's folder: the repo's top-level
    `tests` is not importable by that name, which each package's own tests take."""
    name = "parity_drivers"
    if name not in sys.modules:
        folder = Path(__file__).resolve().parents[5] / "tests" / "parity" / "drivers"
        spec = importlib.util.spec_from_file_location(
            name, folder / "__init__.py", submodule_search_locations=[str(folder)]
        )
        assert spec is not None and spec.loader is not None
        package = importlib.util.module_from_spec(spec)
        sys.modules[name] = package
        spec.loader.exec_module(package)
    return importlib.import_module(f"{name}.discord_driver").DiscordDriver()


@dataclass
class World:
    """One Discord thread of a made-up server, the person's live turn in it, and the server
    the provider's turn calls."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    grant: str
    origin_id: uuid.UUID
    middleware: IdentityMiddleware
    runtime: McpRuntime
    #: Each call that reached a tool: its name, arguments and the card it ran as.
    ran: list[tuple[str, dict[str, Any], uuid.UUID | None]]
    discord: DiscordDriver


def _settings(*, on: bool) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://j10/j10")),
        anthropic=AnthropicSettings(api_key=SecretStr("j10")),
        mcp=McpSettings(jwt_secret=SecretStr(SECRET), public_url=HttpUrl(URL)),
        discord=DiscordSettings(bot_token=SecretStr("j10-bot-token")),
        notebook=NotebookSettings(host_url=HttpUrl("http://nb:8001"), admin_secret=SecretStr("s")),
        features={FEATURE: "on"} if on else {},
        turn=turn_leg(),
    )


async def _none(_: MiddlewareContext) -> str | None:
    return None


async def _world(sessions: async_sessionmaker[AsyncSession], *, on: bool = True) -> World:
    now = dt.datetime.now(dt.UTC)
    grant = f"grant-{uuid.uuid4()}"
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=GUILD)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id=PERSON, tenant=tenant, account=account
        )
        # The person's turn, live and watched, as a chat turn records it.
        origin = await create_origin(
            session, tenant_id=tenant.id, account_id=account.id, platform="discord",
            parent_channel_id=CHANNEL, thread_id=THREAD, responder_ma_agent_id=MA_AGENT,
            responder_name="Researcher", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, chat_session_id=grant, attended=True, started_by="person",
        )  # fmt: skip
    runtime = McpRuntime(
        session_factory=sessions,
        client=build_fake_anthropic(MARouter().dispatch),
        settings=_settings(on=on),
        deployment_default=DeploymentDefault(),
    )
    middleware = IdentityMiddleware(
        subject_resolver=_none, tenant_resolver=_none, role_resolver=_none,
        agent_id_resolver=_none, is_admin_resolver=_none, internal_resolver=_none,
        sessionmaker=sessions,
    )  # fmt: skip
    middleware.attach_host_call_gate(HostCallGate(runtime, public_url=URL))
    return World(
        sessions=sessions,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=MA_AGENT),
        grant=grant,
        origin_id=origin.id,
        middleware=middleware,
        runtime=runtime,
        ran=[],
        discord=_discord_driver(),
    )


@pytest.fixture
async def world(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> World:
    return await _world(committing_sessionmaker)


def _credential(world: World, leg: Leg, **changes: Any) -> AuthIdentity:
    """What the leg's provider turn calls Daimon's server with, in the person's thread."""
    base = auth_identity(
        world.account_id,
        world.tenant_id,
        role=Role.USER,
        platform="discord",
        external_id=GUILD,
        chat_agent_id=world.agent_id,
        platform_user_id=PERSON,
        chat_session_id=world.grant,
        is_chat_execution=True,
        no_confirmation_surface=leg != "managed_agents",
    )
    return replace(base, **changes)


class _Edge(Middleware):
    """The identity edge: seeds the caller as `IdentityMiddleware` does, dispatches it, and
    records each call that reaches a tool."""

    def __init__(self, world: World, identity: AuthIdentity) -> None:
        self._world = world
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        if context.fastmcp_context is not None:
            await context.fastmcp_context.set_state("auth", self._identity, serializable=False)
        ran = self._world.ran

        async def reached(context: MiddlewareContext) -> object:
            message = context.message
            if isinstance(message, CallToolRequestParams) and message.name != "call_tool":
                ran.append((message.name, dict(message.arguments or {}), host_confirmed_call.get()))
            return await call_next(context)

        return await self._world.middleware._dispatch_for_backend(context, reached, self._identity)


def _server(world: World, identity: AuthIdentity) -> FastMCP:
    server = FastMCP("j10")
    register_notebook_tools(server, world.runtime)
    register_publish_tools(server, world.runtime)
    register_demo_workspace_tools(server, world.runtime)
    server.add_transform(AgentChatAwareBM25SearchTransform(max_results=5))
    server.add_middleware(_Edge(world, identity))
    return server


async def _ask(
    world: World,
    identity: AuthIdentity,
    args: Mapping[str, Any] = PUBLISH,
    tool: str = "publish",
) -> str:
    """The provider's turn calls `tool`; any card is posted through Discord's transport."""
    with world.discord.serve_call_cards(guild_id=GUILD, channel_id=THREAD, user_id=PERSON):
        async with Client(_server(world, identity)) as client:
            result = await client.call_tool(tool, dict(args), raise_on_error=False)
    return "".join(getattr(part, "text", "") for part in result.content)


async def _cards(world: World) -> list[HostCallCardRow]:
    async with world.sessions() as session:
        return await list_cards(session, tenant_id=world.tenant_id)


async def _wakes(world: World) -> list[tuple[str, str | None]]:
    async with world.sessions() as session:
        rows = await session.execute(
            text("select reason, requested_work from task_continuations where tenant_id = :t"),
            {"t": world.tenant_id},
        )
        return [(row[0], row[1]) for row in rows]


async def _rang(bell: WakeBell) -> bool:
    """Whether `bell` was rung, read without waiting: a ring returns at once."""
    try:
        async with asyncio.timeout(0):
            await bell.wait(60)
    except TimeoutError:
        return False
    return True


async def _press(
    world: World,
    card: HostCallCardRow,
    *,
    by: str = PERSON,
    action: host_calls.CallAction = "approve",
    discord: DiscordDriver | None = None,
) -> CapturedCard:
    return await (discord or world.discord).press_call_card(
        sessionmaker=world.sessions, card_id=card.id, action=action, user_id=by
    )


def _through(world: World, jtis: list[uuid.UUID]) -> host_calls.CallTool:
    """The wake runner's transport: the minted token's claims, read as the identity edge
    reads them, called on the same server."""

    async def call(token: str, name: str, args: Mapping[str, object]) -> object:
        claims = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})
        jti = uuid.UUID(claims["jti"])
        jtis.append(jti)
        identity = _credential(
            world,
            "managed_agents",
            confirmed_call_id=uuid.UUID(claims["confirmed_call"]),
            chat_agent_id=uuid.UUID(claims["chat_agent_id"]),
            chat_session_id=claims["chat_session_id"],
            token_jti=jti,
        )
        async with Client(_server(world, identity)) as client:
            return await client.call_tool(name, dict(args))

    return call


@contextmanager
def _in_turn(origin_id: uuid.UUID) -> Iterator[None]:
    token = current_execution_origin_id.set(origin_id)
    try:
        yield
    finally:
        current_execution_origin_id.reset(token)


async def _started_by(world: World, starter: str) -> None:
    """Who started the turn live on the person's session now."""
    async with world.sessions.begin() as session:
        await session.execute(
            text("update turn_origins set started_by = :s where chat_session_id = :g"),
            {"s": starter, "g": world.grant},
        )


async def _wake(world: World, seed: str) -> tuple[str, list[uuid.UUID]]:
    """A wake turn in the person's thread, queued with `seed`: its first input, which its
    opening hook builds from the wake's own message (`wake_message`) by running the
    approved calls, and the credentials it minted."""
    jtis: list[uuid.UUID] = []
    runner = host_calls.ConfirmedCallRunner(
        sessionmaker=world.sessions,
        secret=SECRET.encode(),
        tenant_id=world.tenant_id,
        platform="discord",
        thread_id=THREAD,
        executing_agent_id=world.agent_id,
        call_tool=_through(world, jtis),
        clock=lambda: dt.datetime.now(dt.UTC),
    )
    opening = host_calls.confirmed_call_prefix(runner, seed)
    with _in_turn(world.origin_id):
        first = await opening(host_calls.wake_message(seed, opening))
    return first, jtis


async def _spent(world: World, jti: uuid.UUID) -> bool:
    async with world.sessions() as session:
        row = await get_mcp_token(session, jti=jti)
    return row is not None and row.revoked_at is not None


def _reads_plain(card: CapturedCard) -> bool:
    lines = (card.headline, *card.facts)
    return not any(word in line for line in lines for word in CODE_WORDS) and not any(
        mark in line for line in lines for mark in ("{", "```")
    )


def _with_gate(world: World, data: AsyncEngine | None, table: Any = TABLE) -> World:
    """`world` served with the data store `data`, editable notebooks allowed, and a gate
    reading `table`."""
    settings = world.runtime.settings
    notebook = settings.notebook.model_copy(update={"allow_editable": True})
    runtime = replace(
        world.runtime,
        data_engine=data,
        settings=settings.model_copy(update={"notebook": notebook}),
    )
    middleware = IdentityMiddleware(
        subject_resolver=_none, tenant_resolver=_none, role_resolver=_none,
        agent_id_resolver=_none, is_admin_resolver=_none, internal_resolver=_none,
        sessionmaker=world.sessions,
    )  # fmt: skip
    middleware.attach_host_call_gate(HostCallGate(runtime, public_url=URL, table=table))
    return replace(world, runtime=runtime, middleware=middleware)


@asynccontextmanager
async def _store(world: World, *, holds: bool = True) -> AsyncIterator[AsyncEngine]:
    """The journal's database, `public`, holding the world's workspace unless `holds` is
    False: the worker's schema holds main's rows and `public.change_journal` names
    `public.tenants`. Every worker's world has the same workspace, so one test at a time holds
    it there (an advisory lock); its row is removed after, with its journal."""
    engine = create_async_engine(os.environ["DAIMON_DATABASE__TEST_URL"], poolclass=NullPool)
    async with world.sessions() as session:
        schema = (await session.execute(text("select current_schema()"))).scalar_one()
    async with engine.connect() as lock:
        await lock.execute(
            text("select pg_advisory_lock(hashtext(:t))"), {"t": str(world.tenant_id)}
        )
        try:
            if holds:
                async with engine.begin() as conn:
                    await _copy_tenant(conn, schema, world.tenant_id)
            yield engine
        finally:
            async with engine.begin() as conn:
                await conn.execute(
                    text("delete from public.tenants where id = :t"), {"t": world.tenant_id}
                )
            await lock.execute(text("select pg_advisory_unlock_all()"))
    await engine.dispose()


async def _copy_tenant(conn: AsyncConnection, schema: str, tenant_id: uuid.UUID) -> None:
    columns = ", ".join(
        row[0]
        for row in await conn.execute(
            text(
                "select column_name from information_schema.columns where table_name = "
                "'tenants' and table_schema = 'public' and column_name in (select "
                "column_name from information_schema.columns where table_name = 'tenants' "
                "and table_schema = :s)"
            ),
            {"s": schema},
        )
    )
    await conn.execute(
        text(
            f"insert into public.tenants ({columns}) "
            f"select {columns} from {schema}.tenants where id = :t"
        ),
        {"t": tenant_id},
    )


def _link_of(upload_url: str) -> str:
    """The id the upload link's token carries, which the host stores with what it publishes."""
    payload = upload_url.rsplit("/", 1)[1].split(".")[0]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["jti"]


# --- the journey ------------------------------------------------------------------------------


@pytest.mark.parametrize("leg", LEGS)
async def test_j10_one_request_asks_once_and_runs_once(world: World, leg: Leg) -> None:
    """The six steps of one request, on each provider's credential."""
    # 1. The provider's turn calls publish in the person's live thread.
    out = await _ask(world, _credential(world, leg))

    # 2. One card, through Discord's transport, worded for the person; the call waits.
    assert out == WAITING, out
    [posted] = world.discord.captured_cards()
    assert (posted.headline, posted.facts) == NOTEBOOK_CARD, posted
    assert posted.button_labels == ("Approve", "Deny") and _reads_plain(posted), posted
    [card] = await _cards(world)
    expires = int(card.expires_at.timestamp())
    assert posted.footer == f"Only <@{PERSON}> can approve. Expires <t:{expires}:t>.", posted
    assert (card.status, card.reference.get("part"), card.reference.get("rule")) == (
        "pending",
        "notebook",
        "owner",
    )
    assert world.ran == [], "nothing is minted before the press"

    # 3. Another member's Approve changes nothing.
    assert await _press(world, card, by=MEMBER) == posted
    assert await _wakes(world) == [] and not await _rang(world.discord.wake_bell)

    # 4. The person's Approve closes the card, queues the wake and rings the bell.
    approved = await _press(world, card)
    assert (approved.headline, approved.button_labels) == (APPROVED, ())
    assert await _wakes(world) == [("confirmed_call", NOTEBOOK_AFTER)], "not today's seed"
    assert await _rang(world.discord.wake_bell), "the wake runs at once, not at the next poll"

    # 5. The wake runs the approved call once, through the server, and spends its credential;
    # its first input is the call's result, then the queued words, and not today's seed.
    first, jtis = await _wake(world, NOTEBOOK_AFTER)
    assert world.ran == [("publish", PUBLISH, card.id)], world.ran
    result, _, rest = first.partition(NOTEBOOK_AFTER)
    assert all(key in result for key in ("upload_url", "slug", "upload_expires_at")), first
    assert "q3-forecast" in result and rest.strip() == "", first
    assert host_calls.WAKE_SEED not in first, first
    assert [row.status for row in await _cards(world)] == ["applied"]
    assert len(jtis) == 1 and await _spent(world, jtis[0]), "the credential is spent"

    # 6. A second wake runs nothing and says it already ran; asking again makes a new card.
    again, more = await _wake(world, NOTEBOOK_AFTER)
    assert (again, more, len(world.ran)) == (host_calls.ALREADY_RAN_TEXT, [], 1)
    assert await _ask(world, _credential(world, leg)) == WAITING
    assert sorted(row.status for row in await _cards(world)) == ["applied", "pending"]
    newest = world.discord.captured_cards()[-1]
    assert (newest.headline, newest.button_labels) == (NOTEBOOK_CARD[0], ("Approve", "Deny"))
    assert len(world.ran) == 1, "nothing minted without a new press"


async def test_deny_publishes_nothing(world: World) -> None:
    """Deny closes the card in its words; nothing is queued, rung or minted."""
    assert await _ask(world, _credential(world, "managed_agents")) == WAITING
    [card] = await _cards(world)

    denied = await _press(world, card, action="deny")

    assert (denied.headline, denied.button_labels) == (DENIED, ())
    assert await _wakes(world) == [] and not await _rang(world.discord.wake_bell)
    said, jtis = await _wake(world, host_calls.WAKE_SEED)
    assert (said, jtis, world.ran) == (host_calls.WAKE_SEED, [], []), "today's words, as before"
    assert [row.status for row in await _cards(world)] == ["denied"]


async def test_a_failed_mint_wakes_with_the_nothing_published_words(world: World) -> None:
    """The mint refuses after Approve (a lifetime past what the host keeps): the card is
    failed, and the wake's turn starts with the error, then the words that tell the person
    nothing was published."""
    args = {**PUBLISH, "keep_days": 400}
    assert await _ask(world, _credential(world, "managed_agents"), args) == WAITING
    [card] = await _cards(world)
    assert (await _press(world, card)).headline == APPROVED

    assert await _wakes(world) == [("confirmed_call", NOTEBOOK_AFTER)]

    first, jtis = await _wake(world, NOTEBOOK_AFTER)

    [failed] = await _cards(world)
    assert failed.status == "failed" and failed.outcome, failed
    result, _, rest = first.partition(NOTEBOOK_AFTER)
    assert failed.outcome in result and "upload_url" not in result, first
    assert rest.strip() == "" and NOTHING_PUBLISHED in NOTEBOOK_AFTER, first
    assert len(jtis) == 1 and await _spent(world, jtis[0])


async def test_a_press_after_a_restart_continues(world: World) -> None:
    """The card was posted by one bot process; a new one, over the same database, answers
    the press from the button's id alone and rings its own bell."""
    assert await _ask(world, _credential(world, "openai")) == WAITING
    [card] = await _cards(world)
    restarted = _discord_driver()

    approved = await _press(world, card, discord=restarted)

    assert (approved.headline, approved.button_labels) == (APPROVED, ())
    assert await _rang(restarted.wake_bell) and not await _rang(world.discord.wake_bell)
    assert await _wakes(world) == [("confirmed_call", NOTEBOOK_AFTER)]
    first, _ = await _wake(world, NOTEBOOK_AFTER)
    assert "upload_expires_at" in first.partition(NOTEBOOK_AFTER)[0] and [
        name for name, _, _ in world.ran
    ] == ["publish"]


@pytest.mark.parametrize("leg", LEGS)
async def test_with_the_feature_off_it_is_todays_journey(
    committing_sessionmaker: async_sessionmaker[AsyncSession], leg: Leg
) -> None:
    """Off, the default. On Managed Agents nothing asks and the link is minted, as today. On
    OpenAI and Gemini, today's card with today's words: the tool's name and its arguments;
    Approve wakes the turn with today's words."""
    world = await _world(committing_sessionmaker, on=False)

    out = await _ask(world, _credential(world, leg))

    if leg == "managed_agents":
        assert "upload_url" in out and world.discord.captured_cards() == [], out
        assert [name for name, _, _ in world.ran] == ["publish"] and await _cards(world) == []
        return
    # What the call answers while today's card waits is the gate's own concern
    # (`test_notebook_approval.test_feature_off_is_todays_behaviour`), not checked here.
    del out
    assert world.ran == [], "nothing is minted before the press"
    [posted] = world.discord.captured_cards()
    shown = json.dumps(PUBLISH, indent=2, sort_keys=True)
    assert (posted.headline, posted.facts) == (
        "🔧 Researcher wants to run publish",
        (host_calls.json_block(shown),),
    )
    [card] = await _cards(world)
    assert "digest" not in card.reference, "today's card"
    assert (await _press(world, card)).headline == APPROVED
    assert await _wakes(world) == [("confirmed_call", host_calls.WAKE_SEED)]
    # Today's card has no binding, so a new revision of `publish` does not close it.
    first, _ = await _wake(world, host_calls.WAKE_SEED)
    assert "upload_url" in first and [name for name, _, _ in world.ran] == ["publish"], first


def _result(first: str) -> dict[str, Any]:
    """The approved call's answer, as the wake's first input quotes it."""
    [line] = [line for line in first.splitlines() if line.startswith("{")]
    return json.loads(line)


def _args(tool: str, **more: Any) -> dict[str, Any]:
    return {**(PUBLISH if tool == "publish" else {"slug": PUBLISH["slug"]}), **more}


@pytest.mark.parametrize("tool", NOTEBOOK_TOOLS)
async def test_an_approved_publish_is_journaled_for_the_person_who_asked(
    world: World, tool: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The approved call runs from the wake, under no person's turn: the person is the one who
    asked on the card, and their read-only notebook is journaled, labelled with the link's id,
    before the link is returned. Its result carries the Undo words and the private `change`,
    and the person's own Undo takes down that link. An editable one is not journaled and says
    it has no Undo."""
    asked: list[tuple[str, str]] = []

    def host(request: httpx.Request) -> httpx.Response:
        slug, link = request.url.path.split("/")[3], request.headers["If-Match"]
        asked.append((slug, link))
        return httpx.Response(200, json={"slug": slug, "deleted": True, "link": link})

    mock = SimpleNamespace(AsyncClient=lambda: _MockClient(host))
    monkeypatch.setattr(notebook_undo, "httpx", mock)
    async with _store(world) as data:
        world = _with_gate(world, data)
        identity = _credential(world, "managed_agents")
        assert await _ask(world, identity, _args(tool), tool) == WAITING
        [card] = await _cards(world)
        assert card.reference.get("part") == "notebook"
        assert (await _press(world, card)).headline == APPROVED

        await _started_by(world, "routine")  # the wake's turn, which no person started
        first, _ = await _wake(world, NOTEBOOK_AFTER)
        result = _result(first)
        assert result["undo_note"] == UNDO_NOTE
        await _started_by(world, "person")  # the person's next message asks for the Undo
        undone = await _ask(world, identity, {"change": result["change"]}, "undo_change")
        assert undone == take_down.WORDS["removed"]
        assert asked == [(result["slug"], _link_of(result["upload_url"]))]

        assert await _ask(world, identity, _args(tool, editable=True), tool) == WAITING
        editable = (await _cards(world))[-1]
        assert editable.reference.get("part") == "editable_notebook"
        assert (await _press(world, editable)).headline == APPROVED
        first, _ = await _wake(world, NOTEBOOK_AFTER)
        result = _result(first)
        assert ("change" in result, result["undo_note"]) == (False, EDITABLE_NOTE)
        async with data.connect() as conn:
            rows = await conn.execute(
                text("select count(*) from public.change_journal where tenant_id = :t"),
                {"t": world.tenant_id},
            )
            assert rows.scalar_one() == 2, "the publication and its Undo; not the editable one"


async def test_a_publication_the_journal_cannot_hold_returns_no_link(world: World) -> None:
    """The journal refuses the row (here its workspace is not in the store): the call fails
    with the words that say no link was returned, and nothing names an upload link."""
    async with _store(world, holds=False) as data:
        world = _with_gate(world, data)
        assert await _ask(world, _credential(world, "managed_agents")) == WAITING
        [card] = await _cards(world)
        assert (await _press(world, card)).headline == APPROVED

        first, _ = await _wake(world, NOTEBOOK_AFTER)

    ran = first.partition(NOTEBOOK_AFTER)[0]
    assert NOT_PREPARED in ran and '"upload_url"' not in ran, first
    assert [row.status for row in await _cards(world)] == ["failed"]


@pytest.mark.parametrize("tool", NOTEBOOK_TOOLS)
async def test_a_card_asked_before_undo_closes_and_publishes_nothing(
    world: World, tool: str
) -> None:
    """A card asked at the description's earlier revision, before a notebook had an Undo: a
    press closes it with the changed words, and one approved before is failed at its run.
    Neither reaches the tool."""
    earlier = {**TABLE, tool: replace(TABLE[tool], revision=TABLE[tool].revision - 1)}
    asked_before = _with_gate(world, None, earlier)
    identity = _credential(world, "managed_agents")
    for slug in ("first", "second"):
        assert await _ask(asked_before, identity, _args(tool, slug=slug), tool) == WAITING
    pressed, approved = await _cards(world)
    assert pressed.reference.get("revision") == TABLE[tool].revision - 1

    closed = await _press(world, pressed)
    async with world.sessions.begin() as session:
        await host_call_cards.claim(
            session, tenant_id=world.tenant_id, card_id=approved.id, to="approved",
            now=dt.datetime.now(dt.UTC),
        )  # fmt: skip
    first, _ = await _wake(world, NOTEBOOK_AFTER)

    assert closed.headline.endswith(host_calls.CHANGED_TEXT) and closed.button_labels == ()
    ran = first.partition(NOTEBOOK_AFTER)[0]
    assert host_calls.CHANGED_TEXT in ran and '"upload_url"' not in ran, first
    assert world.ran == [] and await _wakes(world) == []
    assert sorted(row.status for row in await _cards(world)) == ["cancelled", "failed"]


class _MockClient(httpx.AsyncClient):
    def __init__(self, host: Callable[[httpx.Request], httpx.Response]) -> None:
        super().__init__(transport=httpx.MockTransport(host))
