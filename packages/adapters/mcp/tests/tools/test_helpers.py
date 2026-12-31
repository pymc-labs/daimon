"""Helper tools: who may be asked, by which turn, and how replies come back."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import helpers as tool
from daimon.adapters.mcp.tools.helpers import HelperAnswer
from daimon.adapters.mcp.tools.setup_target import require_turn_origin
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.features.service import set_workspace_feature
from daimon.core.helper_folder import FOLDER_FULL, FOLDER_FULL_BLOCKED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import agent_owners, helper_asks, helper_folder
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow, UploadedFile
from daimon.core.stores.file_uploads import create_upload, store_upload_content
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import create_origin, mark_serving_helpers
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant, make_web_person
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent_payload
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity


class _World:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self.sessionmaker = sessionmaker
        self.agents: list[dict[str, object]] = []
        self.listings = 0

    def _list(self) -> httpx.Response:
        self.listings += 1
        return list_response(self.agents)

    def runtime(self, public_url: str | None = None, *, keyed: bool = True) -> McpRuntime:
        router = MARouter()
        router.add("GET", r"/v1/agents", lambda _r, _m: self._list())
        client = build_fake_anthropic(router.dispatch)
        return McpRuntime(
            session_factory=self.sessionmaker,
            client=client
            if keyed
            else client.with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER),
            settings=Settings(
                database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test")),
                anthropic=AnthropicSettings(api_key=SecretStr("test")),
                mcp=McpSettings(public_url=HttpUrl(public_url) if public_url else None),
            ),
            deployment_default=DeploymentDefault(),
        )


async def _setup(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    serving: bool = True,
    helper_of: uuid.UUID | None = None,
    sender_foreign: bool = False,
    role: Role = Role.USER,
    folder: bool = False,
) -> tuple[_World, AuthIdentity, TurnOriginRow]:
    """A Slack turn in C1 whose person may ask argon (theirs) and other (pinned to C1),
    but not theirs (another member's), elsewhere (pinned to C9) or gated (by role)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    someone = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="slack",
        parent_channel_id="C1",
        thread_id="1.2",
        responder_ma_agent_id="ag_lead",
        responder_name="lead",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        sender_foreign=sender_foreign,
        shared_channel=False,
        expires_at=now + timedelta(minutes=10),
        now=now,
        chat_session_id="test-session",
        helper_of=helper_of,
    )
    if serving:
        await mark_serving_helpers(
            db_session, origin_id=origin.id, folder_token="folder-secret" if folder else None
        )
    for agent_id, owner in (
        ("ag_argon", account),
        ("ag_elsewhere", account),
        ("ag_theirs", someone),
    ):
        await agent_owners.set_owner(
            db_session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            owner_account_id=owner.id,
            source="created",
        )
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            agent_rules={
                "other": AgentRule(runs_in=("C1",)),
                "gated": AgentRule(runs_in=("C1",), invoker_role_ids=("123",)),
                "elsewhere": AgentRule(runs_in=("C9",)),
            },
        ),
    )
    await db_session.commit()
    world = _World(sessionmaker)
    for agent_id, name in (
        ("ag_lead", "lead"),
        ("ag_argon", "argon"),
        ("ag_gone", "gone"),
        ("ag_other", "other"),
        ("ag_theirs", "theirs"),
        ("ag_elsewhere", "elsewhere"),
        ("ag_gated", "gated"),
    ):
        world.agents.append(
            ma_agent_payload(
                id=agent_id,
                name=name,
                description="Reads papers" if name == "argon" else None,
                metadata={MA_METADATA_KEY_TENANT: str(tenant.id), MA_METADATA_KEY_NAME: name},
                archived_at=now if name == "gone" else None,
            )
        )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=role,
        platform="slack",
        platform_user_id="U1",
        chat_session_id="test-session",
    )
    return world, auth, origin


async def test_the_roster_lists_the_agents_the_person_may_use_here(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker)

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        world.runtime(), auth, origin_context_id=str(origin.id)
    )

    assert [(h.agent_id, h.name, h.purpose) for h in listed.helpers] == [
        ("ag_argon", "argon", "Reads papers"),
        ("ag_other", "other", None),
    ], (
        "their own agent and one pinned here, with no setup; never the answering agent, an "
        "archived one, another member's unrouted agent, one pinned elsewhere or a role-gated one"
    )


@pytest.mark.parametrize(
    ("role", "sender_foreign", "names"),
    [
        (Role.ADMIN, False, ["argon", "other", "theirs"]),
        (Role.USER, True, []),
    ],
)
async def test_an_admin_also_asks_unrouted_agents_and_a_foreign_sender_none(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    role: Role,
    sender_foreign: bool,
    names: list[str],
) -> None:
    world, auth, origin = await _setup(
        db_session, committing_sessionmaker, role=role, sender_foreign=sender_foreign
    )

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        world.runtime(), auth, origin_context_id=str(origin.id)
    )

    assert [h.name for h in listed.helpers] == names


async def test_with_ask_agents_off_only_copies_of_self_may_be_asked(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, serving=False)
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(session, origin_id=origin.id, self_helpers=True)
        await set_workspace_feature(
            session,
            None,
            tenant_id=auth.tenant_id,
            platform="slack",
            key="ask_agents",
            value="off",
            account_id=None,
            surface="cli",
        )
    runtime = world.runtime()

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id)
    )
    assert [h.name for h in listed.helpers] == ["self"]
    with pytest.raises(ToolError, match="An admin can turn on Ask other agents"):
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime,
            auth,
            origin_context_id=str(origin.id),
            helper="argon",
            message="hi",
            wait=False,
        )
    copy = await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id), helper="self", message="hi", wait=False
    )
    assert copy.helper == tool.COPY_NAME, "a copy of itself is still asked"


@pytest.mark.parametrize(
    ("folder", "copies", "ask_agents", "foreign", "names"),
    [
        (True, False, "on", False, ["new", "argon", "other"]),
        (True, True, "on", False, ["self", "new", "argon", "other"]),
        (True, True, "off", False, ["self"]),
        (True, True, "on", True, ["self"]),
        (True, False, "off", False, []),
        (True, False, "on", True, []),
        (False, True, "off", False, ["self"]),
    ],
    ids=[
        "other-agents",
        "and-copies",
        "copies-only",
        "foreign-copies",
        "off",
        "foreign",
        "previous-release",
    ],
)
async def test_new_is_offered_exactly_where_other_agents_may_be_asked(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    folder: bool,
    copies: bool,
    ask_agents: str,
    foreign: bool,
    names: list[str],
) -> None:
    world, auth, origin = await _setup(
        db_session, committing_sessionmaker, serving=False, sender_foreign=foreign
    )
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(
            session,
            origin_id=origin.id,
            self_helpers=copies,
            folder_token="folder-secret" if folder else None,
        )
        await set_workspace_feature(
            session,
            None,
            tenant_id=auth.tenant_id,
            platform="slack",
            key="ask_agents",
            value=ask_agents,
            account_id=None,
            surface="cli",
        )
    ask = partial(
        tool._ask_helper_impl,  # pyright: ignore[reportPrivateUsage]
        world.runtime(),
        auth,
        origin_context_id=str(origin.id),
        message="hi",
        wait=False,
    )

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        world.runtime(), auth, origin_context_id=str(origin.id)
    )
    assert [h.name for h in listed.helpers] == names
    if "new" not in names:
        with pytest.raises(ToolError):
            await ask(helper="new")
    for other in set(names) - {"new"}:
        for given in ({"model": "Astra"}, {"tools": ["web_search"]}):
            with pytest.raises(ToolError, match="Only new takes a model or tools"):
                await ask(helper=other, **given)


@pytest.mark.parametrize(
    ("asker", "keyed", "names"),
    [
        ("lead-sh", True, ["argon", "other", "argon-sh"]),
        ("lead", True, ["argon", "other", "argon-sh"]),
        ("lead-sh", False, ["argon-sh"]),
    ],
    ids=["self-hosted-asker", "claude-asker", "no-anthropic-key"],
)
async def test_a_self_hosted_turn_asks_claude_agents_where_claude_is_available(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    asker: str,
    keyed: bool,
    names: list[str],
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    scope = Scope(
        tenant_id=str(auth.tenant_id),
        account_id=str(auth.account_id),
        principal_id="operator",
        authorization_id="test",
    )
    agents = SelfHostedAgents(committing_sessionmaker)
    ids = {
        name: (
            await agents.create(
                scope,
                AgentSpec(name=name, model=ModelRef(provider=LOOP.provider, id="gpt-6-luna")),
                key=name,
            )
        ).ref.id
        for name in ("lead-sh", "argon-sh")
    }
    async with committing_sessionmaker.begin() as session:
        await agent_owners.set_owner(
            session,
            tenant_id=auth.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=ids["argon-sh"]),
            owner_account_id=auth.account_id,
            source="created",
        )
    responder = ids.get(asker, "ag_lead")
    origin = origin.model_copy(update={"responder_ma_agent_id": responder, "serves_helpers": True})

    with without_anthropic():
        roster = await tool.askable_agents(world.runtime(keyed=keyed), auth, origin)

    assert [h.name for h in roster] == names, (
        "a self-hosted turn lists Claude agents too where this install holds an Anthropic key"
    )
    assert world.listings == (1 if keyed else 0), "with no key, Anthropic is never called"


async def test_an_ask_waits_for_the_helpers_reply(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tool, "WAIT_S", 0.0)
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    runtime = world.runtime()

    started = await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
        runtime,
        auth,
        origin_context_id=str(origin.id),
        helper="argon",
        message="Summarise the paper",
        wait=True,
    )
    assert started.status == "queued", "a wait that times out says the ask is still open"
    async with committing_sessionmaker.begin() as session:
        await helper_asks.finish_ask(
            session,
            ask_id=uuid.UUID(started.ask_id),
            status="done",
            reply="x" * (tool.MAX_REPLY_CHARS + 5),
            now=datetime.now(UTC),
        )
    waited = await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id), ask_ids=[started.ask_id]
    )

    [answer] = waited.answers
    assert (answer.helper, answer.status) == ("argon", "done")
    assert answer.reply is not None and answer.reply.endswith("[reply cut]")


@pytest.mark.parametrize(
    ("serving", "helper", "words"),
    [
        (False, "argon", "can't be asked from this conversation"),
        (True, "lead", "You can ask: argon, other"),
        (True, "ag_gone", "You can ask: argon, other"),
    ],
)
async def test_an_ask_is_refused_outside_a_serving_turn_or_the_roster(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    serving: bool,
    helper: str,
    words: str,
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, serving=serving)

    with pytest.raises(ToolError, match=words):
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            world.runtime(),
            auth,
            origin_context_id=str(origin.id),
            helper=helper,
            message="hi",
            wait=False,
        )


async def test_a_turn_that_serves_no_helpers_is_never_told_to_turn_the_setting_on(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """A routine, watch or relay turn can't ask however the setting stands, so the
    refusal must not send its person to switch `ask_agents` on."""
    world, auth, origin = await _setup(db_session, committing_sessionmaker, serving=False)
    async with committing_sessionmaker.begin() as session:
        await set_workspace_feature(
            session,
            None,
            tenant_id=auth.tenant_id,
            platform="slack",
            key="ask_agents",
            value="off",
            account_id=None,
            surface="cli",
        )

    with pytest.raises(ToolError) as refused:
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            world.runtime(),
            auth,
            origin_context_id=str(origin.id),
            helper="argon",
            message="hi",
            wait=False,
        )
    assert str(refused.value) == "Helpers can't be asked from this conversation."


async def test_a_turn_asks_helpers_a_bounded_number_of_times(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(helper_asks, "MAX_ASKS", 1)
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    runtime = world.runtime()

    async def ask() -> object:
        return await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime,
            auth,
            origin_context_id=str(origin.id),
            helper="argon",
            message="hi",
            wait=False,
        )

    await ask()
    with pytest.raises(ToolError, match="Answer now"):
        await ask()


async def test_a_turn_reads_only_its_own_asks(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        theirs = await helper_asks.create_ask(
            session,
            tenant_id=auth.tenant_id,
            origin_id=(await _setup(db_session, committing_sessionmaker))[2].id,
            helper_agent_id="ag_argon",
            helper_name="argon",
            message="secret",
            now=datetime.now(UTC),
        )

    with pytest.raises(ToolError, match="ask ids ask_helper gave you"):
        await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            world.runtime(), auth, origin_context_id=str(origin.id), ask_ids=[str(theirs.id)]
        )


async def test_a_helpers_turn_cannot_change_the_conversation(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """Hand-offs, fresh starts, setup, timers and asking helpers refuse; other tools run."""
    world, auth, origin = await _setup(db_session, committing_sessionmaker, helper_of=uuid.uuid4())
    runtime = world.runtime()

    assert (await require_turn_origin(runtime, auth, str(origin.id))).id == origin.id
    with pytest.raises(ToolError, match="You are helping another agent"):
        await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id)
        )


async def _landed(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    of_person: bool = False,
    data: bytes = b"a,b",
) -> str:
    """The file `data.csv` the asking agent uploaded with create_file_upload_url; its handle id.

    With `of_person`, a web person's own upload instead."""
    now = datetime.now(UTC)
    async with sessionmaker.begin() as session:
        person_id = None
        if of_person:
            tenant = await get_tenant(session, tenant_id)
            assert tenant is not None, "the tenant exists"
            person_id = (await make_web_person(session, tenant=tenant)).id
        row, token = await create_upload(
            session,
            tenant_id=tenant_id,
            person_id=person_id,
            title="data",
            display_filename="data.csv",
            content_type="text/csv",
            now=now,
        )
        await store_upload_content(session, upload_token=token, data=data, now=now)
    return row.id


async def test_files_go_to_a_helper_and_its_files_come_back_as_links(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ask records the given files; the answer lists the helper's files with links."""
    monkeypatch.setattr(tool, "WAIT_S", 0.0)
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    runtime = world.runtime("https://daimon.example/mcp")
    handle = await _landed(committing_sessionmaker, auth.tenant_id)

    started = await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
        runtime,
        auth,
        origin_context_id=str(origin.id),
        helper="argon",
        message="Chart this",
        wait=False,
        files=[handle],
    )
    ask_id = uuid.UUID(started.ask_id)
    async with committing_sessionmaker.begin() as session:
        await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=1)
        await helper_asks.add_reply_file(
            session,
            ask_id=ask_id,
            file=UploadedFile(id="h9", name="chart.png", size=3),
            max_files=9,
            max_bytes=100,
        )
        await helper_asks.finish_ask(
            session, ask_id=ask_id, status="done", reply="Done", now=datetime.now(UTC)
        )
        [ask] = await helper_asks.list_asks(
            session, tenant_id=auth.tenant_id, origin_id=origin.id, ids=[ask_id]
        )
    [answer] = (
        await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_ids=[started.ask_id]
        )
    ).answers

    assert [f.id for f in ask.files] == [handle], "the ask carries the file it was given"
    assert [(f.id, f.path, f.url) for f in answer.files] == [
        ("h9", "chart.png", f"https://daimon.example/helper-files/{ask.files_token}/h9")
    ], "the helper's file comes back with a download link"


async def test_an_ask_refuses_a_web_persons_private_upload(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """A person's own upload is not an agent's to hand to a helper, even in the same tenant."""
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    handle = await _landed(committing_sessionmaker, auth.tenant_id, of_person=True)

    with pytest.raises(ToolError, match="No uploaded file with handle id"):
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            world.runtime("https://daimon.example/mcp"),
            auth,
            origin_context_id=str(origin.id),
            helper="argon",
            message="hi",
            wait=False,
            files=[handle],
        )


@pytest.mark.parametrize(
    ("public_url", "other_tenant", "words"),
    [
        ("https://daimon.example/mcp", True, "No uploaded file with handle id"),
        (None, False, "no public URL"),
    ],
)
async def test_an_ask_refuses_files_it_cannot_pass(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    public_url: str | None,
    other_tenant: bool,
    words: str,
) -> None:
    """Another tenant's handle, or no public URL to fetch from, refuses the ask."""
    world, auth, origin = await _setup(db_session, committing_sessionmaker)
    owner = (await _setup(db_session, committing_sessionmaker))[1] if other_tenant else auth
    handle = await _landed(committing_sessionmaker, owner.tenant_id)

    with pytest.raises(ToolError, match=words):
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            world.runtime(public_url),
            auth,
            origin_context_id=str(origin.id),
            helper="argon",
            message="hi",
            wait=False,
            files=[handle],
        )


async def test_an_agent_without_native_multiagent_asks_fresh_copies_of_itself(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, serving=False)
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(session, origin_id=origin.id, self_helpers=True)
    runtime = world.runtime()

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id)
    )
    asks = [
        await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), helper="self", message=part, wait=False
        )
        for part in ("first half", "second half")
    ]

    assert [h.name for h in listed.helpers] == ["self", "argon", "other"]
    async with committing_sessionmaker() as session:
        rows = await helper_asks.list_asks(
            session,
            tenant_id=auth.tenant_id,
            origin_id=origin.id,
            ids=[uuid.UUID(a.ask_id) for a in asks],
        )
    assert {(row.helper_agent_id, row.helper_name) for row in rows} == {("ag_lead", tool.COPY_NAME)}
    assert len(rows) == 2


URL = "https://daimon.example/mcp"
ROOT = "https://daimon.example"


async def _put(
    sessionmaker: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    origin: TurnOriginRow,
    path: str,
    data: bytes,
    *,
    ask_id: uuid.UUID | None = None,
) -> None:
    """A file in the turn's folder, written by the asking agent or (with `ask_id`) a helper."""

    async def one() -> AsyncIterator[tuple[str, bytes]]:
        yield path, data

    async with sessionmaker.begin() as session:
        await helper_folder.write_files(
            session,
            access=helper_folder.FolderAccess(origin.id, auth.tenant_id, ask_id),
            files=one(),
            keep_newer=False,
            now=datetime.now(UTC),
        )


async def _asks(
    sessionmaker: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *answers: HelperAnswer,
) -> list[HelperAskRow]:
    """The turn's asks that `answers` are of; all of them when none is given."""
    async with sessionmaker() as session:
        return await helper_asks.list_asks(
            session,
            tenant_id=auth.tenant_id,
            origin_id=origin.id,
            ids=[uuid.UUID(a.ask_id) for a in answers] or None,
        )


async def _ask(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, helper: str, **kw: object
) -> HelperAnswer:
    return await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
        runtime,
        auth,
        origin_context_id=str(origin.id),
        helper=helper,
        message="go",
        wait=False,
        **kw,  # pyright: ignore[reportArgumentType]
    )


async def test_files_in_the_folder_are_shown_to_a_helper_and_handles_are_copied_in(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    await _put(committing_sessionmaker, auth, origin, "pics/cat.png", b"png")
    handle = await _landed(committing_sessionmaker, auth.tenant_id)

    started = await _ask(runtime, auth, origin, "argon", files=["pics/cat.png", handle])

    [ask] = await _asks(committing_sessionmaker, auth, origin, started)
    assert [(f.id, f.size) for f in ask.files] == [("pics/cat.png", 3), ("data.csv", 3)]
    async with committing_sessionmaker() as session:
        held = {f.path for f in await helper_folder.list_files(session, origin_id=origin.id)}
    assert held == {"pics/cat.png", "data.csv"}, "the uploaded file now lives in the folder"
    with pytest.raises(
        ToolError,
        match=r"No file nope.png in the folder.*Put it in the folder first: curl -sS -T <file> \"\S+/helper-folder/\S+/<path>\"",
    ):
        await _ask(runtime, auth, origin, "argon", files=["nope.png"])


async def test_an_uploaded_file_is_put_in_the_folder_once_under_a_name_of_its_own(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    sm = committing_sessionmaker
    world, auth, origin = await _setup(db_session, sm, folder=True)
    runtime, access = world.runtime(URL), helper_folder.FolderAccess(origin.id, auth.tenant_id)
    ours = await _landed(sm, auth.tenant_id)
    same = await _landed(sm, auth.tenant_id)
    other = await _landed(sm, auth.tenant_id, data=b"other")

    async def shown(*files: str) -> list[tuple[str, int]]:
        started = await _ask(runtime, auth, origin, "argon", files=list(files))
        [ask] = await _asks(sm, auth, origin, started)
        return [(f.id, f.size) for f in ask.files]

    async def held() -> dict[str, bytes | None]:
        async with sm() as session:
            return {
                f.path: await helper_folder.read_file(session, origin_id=origin.id, path=f.path)
                for f in await helper_folder.list_files(session, origin_id=origin.id)
            }

    assert await shown(ours, other, same) == [("data.csv", 3), ("data-2.csv", 5)]
    assert await shown("data.csv", ours) == [("data.csv", 3)], "one file named twice is one"

    await _put(sm, auth, origin, "data.csv", b"a,b,edited")
    await _put(sm, auth, origin, "data-2.csv", b"other, edited")
    assert await shown(ours, other) == [("data.csv", 10), ("data-2.csv", 13)]
    edited = {"data.csv": b"a,b,edited", "data-2.csv": b"other, edited"}
    assert await held() == edited, "asking again must not put the upload over an edit"

    async with sm.begin() as session:
        await helper_folder.delete_file(
            session, access=access, path="data.csv", now=datetime.now(UTC)
        )
    assert await shown(other) == [("data-2.csv", 13)], "its own name is still where it is"
    assert await shown(ours) == [("data.csv", 3)], "a deleted file is written again"
    assert await held() == {**edited, "data.csv": b"a,b"}


async def test_a_title_is_one_line_cut_at_sixty_characters(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)

    started = await _ask(
        world.runtime(URL), auth, origin, "argon", title="Read\nthe   paper " + "x" * 80
    )

    [ask] = await _asks(committing_sessionmaker, auth, origin, started)
    assert ask.title == ("Read the paper " + "x" * 80)[:60]


async def test_a_helper_asked_again_by_ask_id_keeps_its_conversation_and_checks(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(
            session, origin_id=origin.id, self_helpers=True, folder_token="folder-secret"
        )
    runtime = world.runtime(URL)
    first = await _ask(runtime, auth, origin, "argon", title="Read it")
    copy = await _ask(runtime, auth, origin, "self", title="Part one")

    again = await _ask(runtime, auth, origin, first.ask_id)
    copy_again = await _ask(runtime, auth, origin, copy.ask_id, title="Part two")
    other_copy = await _ask(runtime, auth, origin, "self")

    one, two, three, four, five = await _asks(
        committing_sessionmaker, auth, origin, first, copy, again, copy_again, other_copy
    )
    assert (three.helper_agent_id, three.helper_name, three.title) == (
        "ag_argon",
        "argon",
        "Read it",
    )
    assert one.conversation == three.conversation, "the same conversation"
    assert (two.lane or "").startswith("self~"), "a copy has a lane of its own"
    assert (four.lane, four.helper_name, four.title) == (two.lane, "Your copy", "Part two")
    assert five.lane not in (None, two.lane), "a new copy is a new conversation"
    with pytest.raises(ToolError, match="No ask with that id"):
        await _ask(runtime, auth, origin, str(uuid.uuid4()))
    async with committing_sessionmaker.begin() as session:
        await set_access_policy(
            session,
            tenant_id=auth.tenant_id,
            policy=TenantAccessPolicy(agent_rules={"argon": AgentRule(runs_in=("C9",))}),
        )
    with pytest.raises(ToolError, match="You can't ask that agent here"):
        await _ask(runtime, auth, origin, first.ask_id)


async def test_a_copy_is_not_asked_again_in_a_turn_the_previous_release_serves(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, serving=False)
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(session, origin_id=origin.id, self_helpers=True)
    runtime = world.runtime(URL)
    copy = await _ask(runtime, auth, origin, "self")
    other = await _ask(runtime, auth, origin, "argon")

    with pytest.raises(ToolError, match="A copy can't be asked again in this message"):
        await _ask(runtime, auth, origin, copy.ask_id)
    again = await _ask(runtime, auth, origin, other.ask_id)

    one, two, three = await _asks(committing_sessionmaker, auth, origin, copy, other, again)
    assert (one.lane, two.lane, three.lane) == (None, None, None), "no lanes on the old desk"
    assert three.helper_agent_id == "ag_argon"
    with pytest.raises(ToolError, match="Helpers can't be stopped in this message"):
        await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_id=other.ask_id
        )
    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id)
    )
    assert listed.folder is None, "no folder to point at"


async def test_an_answer_lists_only_what_its_own_helper_put_in_the_folder(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tool, "MAX_ANSWER_FILES", 2)
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    mine = await _ask(runtime, auth, origin, "argon")
    theirs = await _ask(runtime, auth, origin, "other")
    mine_id, theirs_id = uuid.UUID(mine.ask_id), uuid.UUID(theirs.ask_id)
    async with committing_sessionmaker.begin() as session:
        await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=2)
    for path in ("argon/a.txt", "argon/b.txt", "argon/reply.md"):
        await _put(committing_sessionmaker, auth, origin, path, b"abc", ask_id=mine_id)
    await _put(committing_sessionmaker, auth, origin, "other/c.txt", b"c", ask_id=theirs_id)
    await _put(committing_sessionmaker, auth, origin, "mine.txt", b"m")
    async with committing_sessionmaker.begin() as session:
        for ask_id in (mine_id, theirs_id):
            await helper_asks.finish_ask(
                session,
                ask_id=ask_id,
                status="done",
                reply="x" * (tool.MAX_REPLY_CHARS + 1) if ask_id == mine_id else "ok",
                now=datetime.now(UTC),
            )

    waited = await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id), ask_ids=[mine.ask_id, theirs.ask_id]
    )

    first, second = waited.answers
    token = "folder-secret"
    assert [(f.path, f.size, f.url) for f in first.files] == [
        ("argon/a.txt", 3, f"{ROOT}/helper-folder/{token}/argon/a.txt"),
        ("argon/b.txt", 3, f"{ROOT}/helper-folder/{token}/argon/b.txt"),
    ]
    assert first.more_files == 1, "past the cap, the rest are counted"
    assert first.reply is not None and first.reply.endswith(
        "[reply cut; all of it is in argon/reply.md]"
    )
    assert [f.path for f in second.files] == ["other/c.txt"]


async def test_waiting_for_the_first_returns_when_one_is_over(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    one = await _ask(runtime, auth, origin, "argon")
    two = await _ask(runtime, auth, origin, "other")
    async with committing_sessionmaker.begin() as session:
        await helper_asks.finish_ask(
            session, ask_id=uuid.UUID(two.ask_id), status="done", reply="ok", now=datetime.now(UTC)
        )
    ids = [one.ask_id, two.ask_id]

    with monkeypatch.context() as patched:
        patched.setattr(tool, "WAIT_S", 3600.0)  # Out of time it answers the same.
        async with hang_limit("the first reply"):
            first = await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
                runtime, auth, origin_context_id=str(origin.id), ask_ids=ids, first=True
            )

    assert [(a.helper, a.status) for a in first.answers] == [("argon", "queued"), ("other", "done")]


async def test_a_helper_is_stopped_with_the_rest_of_its_conversation(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    one = await _ask(runtime, auth, origin, "argon")
    queued = await _ask(runtime, auth, origin, "argon")
    other = await _ask(runtime, auth, origin, "other")

    stopped = await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id), ask_id=one.ask_id
    )

    assert (stopped.ask_id, stopped.status) == (one.ask_id, "stopped"), "it returns at once"
    assert stopped.reply == "argon was stopped before it started."
    first, second, third = await _asks(committing_sessionmaker, auth, origin, one, queued, other)
    assert (first.status, second.status, third.status) == ("stopped", "stopped", "queued")
    with pytest.raises(ToolError, match="No ask with that id"):
        await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_id=str(uuid.uuid4())
        )


async def test_stopping_a_helper_by_an_earlier_ask_answers_with_the_one_that_was_running(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)

    async def running() -> HelperAnswer:
        ask = await _ask(runtime, auth, origin, "argon")
        async with committing_sessionmaker.begin() as session:
            await helper_asks.claim_queued(
                session, origin_id=origin.id, skip_conversations=(), limit=1
            )
        return ask

    async def stop(ask: HelperAnswer) -> tuple[str, str]:
        answer = await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_id=ask.ask_id
        )
        return answer.ask_id, answer.status

    earlier = await running()
    async with committing_sessionmaker.begin() as session:
        await helper_asks.finish_ask(
            session,
            ask_id=uuid.UUID(earlier.ask_id),
            status="done",
            reply="ok",
            now=datetime.now(UTC),
        )
    assert await stop(earlier) == (earlier.ask_id, "done"), "nothing was open"
    later = await running()
    with monkeypatch.context() as patched:
        patched.setattr(tool, "STOP_GRACE_S", 0)
        stopped = await stop(earlier)
    assert stopped == (later.ask_id, "running"), "no desk has stopped it yet"


async def test_the_list_gives_this_turns_asks_and_the_folder_commands(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    started = await _ask(runtime, auth, origin, "argon", title="Read it")

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id)
    )

    assert [(a.ask_id, a.helper, a.title, a.status) for a in listed.asks] == [
        (started.ask_id, "argon", "Read it", "queued")
    ]
    assert listed.folder is not None
    assert f"{ROOT}/helper-folder/folder-secret" in listed.folder.pull


async def test_an_agent_that_cannot_reach_the_folder_is_told_instead_of_handed_commands(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime, host = world.runtime(URL), urlsplit(URL).hostname
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(
            session, origin_id=origin.id, folder_token="folder-secret", folder_blocked=True
        )
    made = await _ask(runtime, auth, origin, "argon")
    async with committing_sessionmaker.begin() as session:
        await helper_asks.claim_queued(session, origin_id=origin.id, skip_conversations=(), limit=1)
    await _put(
        committing_sessionmaker, auth, origin, "argon/a.txt", b"abc", ask_id=uuid.UUID(made.ask_id)
    )

    listed = await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, auth, origin_context_id=str(origin.id)
    )
    with monkeypatch.context() as patched:
        patched.setattr(tool, "WAIT_S", 0.0)  # That helper is still at work.
        waited = await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_ids=[made.ask_id]
        )
    shown = await _ask(runtime, auth, origin, "other", files=["argon/a.txt"])
    with pytest.raises(ToolError) as refused:
        await _ask(runtime, auth, origin, "other", files=["nope.txt"])

    assert "No file nope.txt" in str(refused.value) and "curl" not in str(refused.value)
    assert (listed.folder_note or "-") in str(refused.value), "what it can do instead"
    assert listed.folder is None, "its commands would fail there"
    assert listed.folder_note is not None and f"allowing {host}" in listed.folder_note
    [answer] = waited.answers
    assert [(f.path, f.url) for f in answer.files] == [("argon/a.txt", None)]
    assert answer.folder_note == listed.folder_note, "it may never have listed its helpers"
    [ask] = await _asks(committing_sessionmaker, auth, origin, shown)
    assert [f.id for f in ask.files] == ["argon/a.txt"], "another helper can still be shown it"


async def test_an_upload_that_cannot_go_in_the_folder_refuses_the_ask(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    await _put(committing_sessionmaker, auth, origin, "data.csv/inner.txt", b"x")
    handle = await _landed(committing_sessionmaker, auth.tenant_id)

    with pytest.raises(
        ToolError, match=r"^data.csv can't .*\. Upload it again under another name\.$"
    ):
        await _ask(world.runtime(URL), auth, origin, "argon", files=[handle])

    assert await _asks(committing_sessionmaker, auth, origin) == [], "no ask was made"


@pytest.mark.parametrize(
    ("blocked", "words"),
    [(False, FOLDER_FULL), (True, FOLDER_FULL_BLOCKED)],
    ids=["can-delete", "cannot-reach-it"],
)
async def test_an_upload_the_folder_has_no_room_for_refuses_the_ask(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    blocked: bool,
    words: str,
) -> None:
    """What the agent is told to do is something it can do from its own sandbox."""
    monkeypatch.setattr(helper_folder, "MAX_FOLDER_FILES", 1)
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    async with committing_sessionmaker.begin() as session:
        await mark_serving_helpers(
            session, origin_id=origin.id, folder_token="folder-secret", folder_blocked=blocked
        )
    await _put(committing_sessionmaker, auth, origin, "kept.txt", b"x")
    handle = await _landed(committing_sessionmaker, auth.tenant_id)

    with pytest.raises(ToolError) as refused:
        await _ask(world.runtime(URL), auth, origin, "argon", files=[handle])

    assert str(refused.value) == words
    assert await _asks(committing_sessionmaker, auth, origin) == [], "no ask was made"


async def test_waiting_and_stopping_say_which_ids_they_take(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)

    for ids, words in (
        ([], "Say which helpers to wait for: pass their ask ids."),
        (["argon"], "Use the ask ids ask_helper gave you for this message."),
    ):
        with pytest.raises(ToolError) as refused:
            await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
                runtime, auth, origin_context_id=str(origin.id), ask_ids=ids
            )
        assert str(refused.value) == words
    with pytest.raises(ToolError) as refused:
        await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, auth, origin_context_id=str(origin.id), ask_id="argon"
        )
    assert str(refused.value) == "Use an ask id ask_helper gave you for this message."


async def test_waiting_reads_the_folder_only_when_it_returns(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, auth, origin = await _setup(db_session, committing_sessionmaker, folder=True)
    runtime = world.runtime(URL)
    started = await _ask(runtime, auth, origin, "argon")
    sent: list[str] = []
    bind = committing_sessionmaker.kw["bind"].sync_engine

    def record(_conn: object, _cur: object, statement: str, *_rest: object) -> None:
        sent.append(statement)

    async def polled() -> bool:
        return sum("FROM helper_asks" in sql for sql in sent) > 1

    event.listen(bind, "before_cursor_execute", record)
    try:
        with monkeypatch.context() as patched:
            patched.setattr(tool, "_POLL_S", 0.0)
            async with hang_limit("the helper's reply"), asyncio.TaskGroup() as tasks:
                waiting = tasks.create_task(
                    tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
                        runtime, auth, origin_context_id=str(origin.id), ask_ids=[started.ask_id]
                    )
                )
                assert await eventually(polled), "it looks again until the helper is done"
                async with committing_sessionmaker.begin() as session:
                    await helper_asks.finish_ask(
                        session,
                        ask_id=uuid.UUID(started.ask_id),
                        status="done",
                        reply="ok",
                        now=datetime.now(UTC),
                    )
    finally:
        event.remove(bind, "before_cursor_execute", record)

    assert [answer.status for answer in waiting.result().answers] == ["done"]
    assert sum("FROM helper_folder_files" in sql for sql in sent) == 1


class _As(Middleware):
    """Stands in for the identity edge: every call is this agent's."""

    def __init__(self, auth: AuthIdentity) -> None:
        self._auth = auth

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        assert context.fastmcp_context is not None, "every request has a context"
        await context.fastmcp_context.set_state("auth", self._auth, serializable=False)
        return await call_next(context)


async def test_what_the_model_gives_each_tool_reaches_it(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other tests call what is behind the tools; this one calls them as a model does."""
    sm = committing_sessionmaker
    world, auth, origin = await _setup(db_session, sm, folder=True)
    await _put(sm, auth, origin, "notes.txt", b"abc")
    mcp = FastMCP("helpers", middleware=[_As(auth)])
    tool.register_helper_tools(mcp, world.runtime(URL))

    async with hang_limit("the helper tools"), Client(mcp) as client:

        async def call(name: str, **given: object) -> dict[str, Any]:
            done = await client.call_tool(name, {"origin_context_id": str(origin.id), **given})
            assert done.structured_content is not None, f"{name} answers with data"
            return done.structured_content

        reader = await call(
            "ask_helper",
            helper="argon",
            message="Read the notes",
            title="Reading",
            files=["notes.txt"],
            wait=False,
        )
        thinker = await call(
            "ask_helper",
            helper="new",
            message="Think it over",
            title="Thinking",
            tools=["web_search"],
            wait=False,
        )
        with pytest.raises(ToolError, match="Only new takes a model or tools"):
            await call("ask_helper", helper="argon", message="go", model="Astra", wait=False)
        stopped = await call("stop_helper", ask_id=reader["ask_id"])
        asked = [thinker["ask_id"], reader["ask_id"]]
        with monkeypatch.context() as patched:
            patched.setattr(tool, "WAIT_S", 3600.0)  # Out of time it answers the same.
            first = await call("wait_for_helpers", ask_ids=asked, first=True)
        listed = await call("list_helpers")

    one, two = await _asks(sm, auth, origin)
    assert (one.helper_name, one.message, one.title) == ("argon", "Read the notes", "Reading")
    assert [f.id for f in one.files] == ["notes.txt"]
    assert (two.message, two.title, two.files) == ("Think it over", "Thinking", [])
    assert two.setup is not None and two.setup.tools == ("web_search",)
    assert (stopped["ask_id"], stopped["status"]) == (reader["ask_id"], "stopped")
    statuses = {answer["ask_id"]: answer["status"] for answer in first["answers"]}
    assert statuses == {reader["ask_id"]: "stopped", thinker["ask_id"]: "queued"}
    assert [line["title"] for line in listed["asks"]] == ["Reading", "Thinking"]
