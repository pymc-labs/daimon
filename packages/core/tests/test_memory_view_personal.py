"""The `memory forget-mine` logic shared by Discord, Slack and Teams."""

from __future__ import annotations

import uuid

import pytest
from anthropic import AsyncAnthropic
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import AnthropicMemoryStore, selfhosted_store
from daimon.core.memory_view import (
    ChannelAgent,
    MemoryRequest,
    PersonalMemoryReply,
    get_own_personal_memory_store,
    is_strict_memory_args,
    parse_memory_args,
    personal_memory_reply,
    resolve_channel_agent,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
from daimon.core.stores.identity import (
    find_platform_principal,
    get_or_create_platform_principal,
    mark_principal_foreign,
)
from daimon.core.stores.selfhosted_memory import personal_scope
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.turn_hold import RequesterOrg, TurnHold
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec as RecordAgentSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

DEFAULT = DeploymentDefault(agent_name="daimon", environment_name="default")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (None, MemoryRequest("invalid")),
        ("", MemoryRequest("invalid")),
        ("/notes/a.md", MemoryRequest("invalid")),
        ("mine", MemoryRequest("invalid")),
        ("MINE /style.md", MemoryRequest("invalid")),
        ("forget-mine", MemoryRequest("forget_ask")),
        ("forget-mine abc123", MemoryRequest("forget_confirm", "abc123")),
    ],
)
def test_parse_memory_args(text: str | None, expected: MemoryRequest) -> None:
    assert parse_memory_args(text) == expected


@pytest.mark.parametrize(
    ("text", "strict"),
    [
        ("/notes/a.md", True),
        ("mine", True),
        ("mine /a.md", True),
        ("mine is the best agent", False),
        ("forget-mine", True),
        ("forget-mine abc123", True),
        ("forget-mine everything please", False),
        ("what do you remember", False),
    ],
)
def test_strict_args_tell_a_command_from_prose(text: str, strict: bool) -> None:
    assert is_strict_memory_args(text) is strict


def test_memory_command_accepts_only_forgetting() -> None:
    assert parse_memory_args("forget-mine") == MemoryRequest("forget_ask")
    assert parse_memory_args("forget-mine abc123") == MemoryRequest("forget_confirm", "abc123")
    for text in (None, "", "mine", "mine /notes.md", "/notes.md"):
        assert parse_memory_args(text).kind == "invalid"


async def _store(client: AsyncAnthropic, files: dict[str, str]) -> str:
    store = await client.beta.memory_stores.create(name="personal x", description="d")
    for path, content in files.items():
        await client.beta.memory_stores.memories.create(store.id, path=path, content=content)
    return store.id


async def _code(client: AsyncAnthropic, store_id: str) -> str:
    """The code the `forget-mine` preview offers for the store as it is now."""
    asked = await _reply(client, store_id, MemoryRequest("forget_ask"))
    assert asked.hint is not None
    return asked.hint.split()[-1]


async def _reply(
    client: AsyncAnthropic, store_id: str | None, request: MemoryRequest
) -> PersonalMemoryReply:
    store = None if store_id is None else AnthropicMemoryStore(client, store_id)
    return await personal_memory_reply(
        store, agent_name="daimon", request=request, command="/memory"
    )


async def test_forget_needs_the_code_it_was_shown_and_touches_no_other_store() -> None:
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    mine = await _store(client, {"/style.md": "tabs", "/tone.md": "brief"})
    theirs = await _store(client, {"/style.md": "spaces"})

    asked = await _reply(client, mine, MemoryRequest("forget_ask"))
    assert len(state.memories[mine]) == 2, "asking deletes nothing"
    code = await _code(client, mine)
    assert asked.hint is not None and code in asked.hint

    wrong = await _reply(client, mine, MemoryRequest("forget_confirm", await _code(client, theirs)))
    assert wrong.title.startswith("Nothing was deleted")
    assert len(state.memories[mine]) == 2

    done = await _reply(client, mine, MemoryRequest("forget_confirm", code))
    assert done.title.startswith("Deleted 2 files")
    assert state.memories[mine] == []
    assert len(state.memories[theirs]) == 1, "another store is never touched"


async def test_a_code_goes_stale_when_the_memory_changes() -> None:
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    mine = await _store(client, {"/style.md": "tabs"})
    code = await _code(client, mine)
    await client.beta.memory_stores.memories.create(mine, path="/new.md", content="x")

    reply = await _reply(client, mine, MemoryRequest("forget_confirm", code))

    assert reply.title.startswith("Nothing was deleted")
    assert len(state.memories[mine]) == 2


async def test_forget_preview_contains_no_paths_or_content() -> None:
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    mine = await _store(client, {"/style.md": "tabs"})

    preview = await _reply(client, mine, MemoryRequest("forget_ask"))
    assert "/style.md" not in str(preview) and "tabs" not in str(preview)
    assert "all of your notes" in preview.title
    assert len(state.memories[mine]) == 1
    none = await _reply(client, None, MemoryRequest("forget_ask"))
    assert none.title == "You have no personal memory with daimon."


async def test_forget_deletes_only_the_previewed_memories_and_keeps_new_ones() -> None:
    """A live conversation writes a memory between the preview and the deletion:
    the code still matches the snapshot it was checked against, so the previewed
    memory goes, and the new one, which nobody confirmed, is kept and reported."""
    import httpx

    state = FakeMemoryStoreState()
    handler = make_fake_memory_store_handler(state)
    armed = False
    store_id = ""

    def concurrent_write(request: httpx.Request) -> httpx.Response:
        nonlocal armed
        response = handler(request)
        if (
            armed
            and request.method == "GET"
            and request.url.path == f"/v1/memory_stores/{store_id}/memories"
        ):
            armed = False
            # Right after the confirmation's own listing: a chat writes a file.
            new = {**state.memories[store_id][0], "id": "mem_new", "path": "/new.md"}
            state.memories[store_id].append({**new, "content_sha256": "f" * 64})
        return response

    client = build_fake_anthropic(concurrent_write)
    store_id = await _store(client, {"/old.md": "old preference"})
    code = await _code(client, store_id)
    armed = True

    reply = await _reply(client, store_id, MemoryRequest("forget_confirm", code))

    assert [m["path"] for m in state.memories[store_id]] == ["/new.md"]
    assert reply.title.startswith("Deleted 1 file ")
    assert "Kept 1 file" in reply.title


async def test_forget_keeps_a_memory_whose_content_changed_after_the_preview() -> None:
    """The deletion carries each memory's listed content hash: one rewritten after
    the preview fails that precondition and is kept."""
    import httpx

    state = FakeMemoryStoreState()
    handler = make_fake_memory_store_handler(state)
    store_id = ""
    rewritten = False

    def rewrite_before_delete(request: httpx.Request) -> httpx.Response:
        nonlocal rewritten
        if request.method == "DELETE" and not rewritten:
            rewritten = True
            state.memories[store_id][0]["content_sha256"] = "e" * 64
        return handler(request)

    client = build_fake_anthropic(rewrite_before_delete)
    store_id = await _store(client, {"/style.md": "tabs"})
    code = await _code(client, store_id)

    reply = await _reply(client, store_id, MemoryRequest("forget_confirm", code))

    assert [m["path"] for m in state.memories[store_id]] == ["/style.md"]
    assert reply.title.startswith("Deleted 0 files") and "Kept 1 file" in reply.title


async def _channel_agent_client(tenant_id: uuid.UUID) -> AsyncAnthropic:
    client = build_fake_anthropic(
        combine_handlers(
            make_fake_memory_store_handler(FakeMemoryStoreState()), make_fake_ma_handler()
        )
    )
    await client.beta.agents.create(
        name="daimon",
        model="claude-sonnet-4-6",
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "daimon"},
    )
    return client


async def test_forget_mine_in_a_shared_channel_never_opens_the_personal_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    client = await _channel_agent_client(tenant.id)
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U1"
    )
    record = [agent async for agent in client.beta.agents.list()][0]
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=str(record.id))
    personal = await client.beta.memory_stores.create(name="personal", description="test")
    await client.beta.memory_stores.memories.create(personal.id, path="/mine.md", content="private")
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=principal.account_id,
        memory_store_id=personal.id,
    )
    await mark_channel_shared(
        db_session, tenant_id=tenant.id, platform="slack", channel_id="C1", source="platform"
    )
    await db_session.commit()
    agent = await resolve_channel_agent(
        db_session_factory,
        client,
        tenant_id=tenant.id,
        platform="slack",
        user_id="U1",
        channel_id="C1",
        default=DEFAULT,
        requester_org=RequesterOrg.HOST,
        channel_shared=False,
    )
    assert agent is not None and agent.hold == TurnHold("slack", "C1", client=False)
    assert await get_own_personal_memory_store(db_session_factory, client, agent) is None
    unheld = await resolve_channel_agent(
        db_session_factory,
        client,
        tenant_id=tenant.id,
        platform="slack",
        user_id="U1",
        channel_id="C9",
        default=DEFAULT,
        requester_org=RequesterOrg.HOST,
        channel_shared=False,
    )
    assert unheld is not None and unheld.hold is None
    own = await get_own_personal_memory_store(db_session_factory, client, unheld)
    assert own is not None and own.id == personal.id
    assert [row.path for row in await own.records()] == ["/mine.md"]
    for request in (MemoryRequest("forget_ask"), MemoryRequest("forget_confirm", "abcdef")):
        reply = await personal_memory_reply(
            await get_own_personal_memory_store(db_session_factory, client, agent),
            agent_name="daimon",
            request=request,
            command="/memory",
            held=True,
        )
        assert reply.title == "Personal notes aren't used in this channel."


async def test_recorded_foreign_member_is_held_despite_a_live_host_signal(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    client = await _channel_agent_client(tenant.id)
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U1"
    )
    record = [agent async for agent in client.beta.agents.list()][0]
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=str(record.id))
    personal = await client.beta.memory_stores.create(name="personal", description="test")
    await client.beta.memory_stores.memories.create(personal.id, path="/mine.md", content="private")
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=principal.account_id,
        memory_store_id=personal.id,
    )
    await mark_principal_foreign(db_session, principal_id=principal.id, home_id="outside")
    await db_session.commit()
    agent = await resolve_channel_agent(
        db_session_factory,
        client,
        tenant_id=tenant.id,
        platform="slack",
        user_id="U1",
        channel_id="C1",
        default=DEFAULT,
        requester_org=RequesterOrg.HOST,
        channel_shared=False,
    )
    assert agent is not None and agent.hold == TurnHold("slack", "C1", client=True)
    assert await get_own_personal_memory_store(db_session_factory, client, agent) is None
    assert [
        row.path
        async for row in await client.beta.memory_stores.memories.list(personal.id, path_prefix="/")
    ] == ["/mine.md"]


@pytest.mark.parametrize(
    ("requester_org", "channel_shared"),
    [
        (RequesterOrg.UNKNOWN, False),
        (RequesterOrg.OTHER, False),
        (RequesterOrg.OUTSIDER, False),
        (RequesterOrg.HOST, True),
    ],
)
async def test_unproven_requester_resolves_a_held_agent_without_committing_a_person(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    requester_org: RequesterOrg,
    channel_shared: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    client = await _channel_agent_client(tenant.id)
    await db_session.commit()
    agent = await resolve_channel_agent(
        db_session_factory,
        client,
        tenant_id=tenant.id,
        platform="slack",
        user_id="U1",
        channel_id="C1",
        default=DEFAULT,
        requester_org=requester_org,
        channel_shared=channel_shared,
    )
    assert agent is not None and agent.hold is not None
    assert await get_own_personal_memory_store(db_session_factory, client, agent) is None
    async with db_session_factory() as session:
        assert (
            await find_platform_principal(
                session, tenant_id=tenant.id, platform="slack", external_id="U1"
            )
            is None
        )


async def test_isolated_channel_hides_the_agent_from_forget_mine(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    client = await _channel_agent_client(tenant.id)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(channel_rules={"C1": ChannelRule(readers="own", writers="own")}),
    )
    await db_session.commit()
    assert (
        await resolve_channel_agent(
            db_session_factory,
            client,
            tenant_id=tenant.id,
            platform="slack",
            user_id="U1",
            channel_id="C1",
            default=DEFAULT,
            requester_org=RequesterOrg.HOST,
            channel_shared=False,
        )
        is None
    )


async def test_forget_mine_clears_a_daimon_owned_store_and_no_one_elses(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    me = (
        await get_or_create_platform_principal(
            db_session, tenant_id=tenant.id, platform="slack", external_id="U1"
        )
    ).account_id
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    record = await create_owned_record(
        db_session_factory,
        RecordAgentSpec(name="daimon", model=ModelRef(provider="selfhosted", id="test-model")),
        scope=owned_scope(tenant.id, None),
        tenant_id=tenant.id,
    )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=str(record.id))
    stores = []
    for account_id, path in ((me, "/mine.md"), (other.id, "/theirs.md")):
        store = await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            scope=personal_scope(account_id),
            create=True,
            account_id=account_id,
        )
        assert store is not None and await store.create(path, "private")
        stores.append(store)
    client = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    agent = await resolve_channel_agent(
        db_session_factory,
        client,
        tenant_id=tenant.id,
        platform="slack",
        user_id="U1",
        channel_id="C1",
        default=DEFAULT,
        requester_org=RequesterOrg.HOST,
        channel_shared=False,
    )
    assert agent is not None and agent.agent_id == agent_id and agent.daimon_memory
    assert agent.hold is None
    provider = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))
    claude_record = ChannelAgent("daimon", tenant.id, agent_id, me)
    assert await get_own_personal_memory_store(db_session_factory, provider, claude_record) is None
    assert [row.path for row in await stores[0].records()] == ["/mine.md"]
    own = await get_own_personal_memory_store(db_session_factory, client, agent)
    assert own is not None
    preview = await personal_memory_reply(
        own, agent_name="daimon", request=MemoryRequest("forget_ask"), command="/memory"
    )
    assert preview.hint is not None
    code = preview.hint.split()[-1]
    result = await personal_memory_reply(
        own,
        agent_name="daimon",
        request=MemoryRequest("forget_confirm", code),
        command="/memory",
    )
    assert result.title.startswith("Deleted 1 file")
    assert await stores[0].records() == []
    assert [row.path for row in await stores[1].records()] == ["/theirs.md"]


async def test_keyless_provider_personal_store_read_explains_the_missing_key(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    await db_session.commit()
    agent = ChannelAgent("daimon", tenant.id, uuid.uuid4(), uuid.uuid4())
    keyless = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    with pytest.raises(DaimonError, match="needs an Anthropic key"):
        await get_own_personal_memory_store(db_session_factory, keyless, agent)
