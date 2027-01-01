"""archive_channel_copy: only a closing channel's own copy goes, with its rule and default."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import MagicMock

import anthropic
import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import CALL_ORIGIN
from daimon.adapters.mcp.tools.channel_copies import (
    ArchiveChannelCopyResult,
    _archive_channel_copy_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.channel_rules import (
    _set_channel_rule_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_changes import ChannelActor
from daimon.core.channel_copies import ChannelCopyArchiveRefused
from daimon.core.channel_settings import retire_channel_copy
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CHANNEL_COPY,
    MA_METADATA_KEY_NAME,
    build_metadata,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, TenantScopeRef
from daimon.core.stores import access_policy
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_avatars import AvatarLink, get_agent_avatar
from daimon.core.stores.domain import Role
from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token
from daimon.core.stores.scoped_config_read import list_propagations_for_tenant
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.policy_races import (
    ASSISTANT,
    change_during_rename,
    rename_during_change,
    stored_policy,
)
from daimon.testing.room_spaces import record_steps, save_space_agents, save_unreadable_policy
from fastmcp.exceptions import ToolError
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

ROOM = "111111111111111111"
OTHER = "222222222222222222"
COPY = "channel-111111"
OWN = ChannelRule(readers="own", writers="own")


@pytest.fixture(autouse=True)
def _inside_the_channels() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]
    """These calls come from inside the channels they change (a private channel is inside-only)."""
    token = CALL_ORIGIN.set(frozenset({ROOM, OTHER}))
    yield
    CALL_ORIGIN.reset(token)


class _World:
    def __init__(self, tenant_id: uuid.UUID, account_id: uuid.UUID, state: FakeMAState) -> None:
        self.tenant_id, self.account_id, self.state = tenant_id, account_id, state

    def auth(self, *, admin: bool = True, scopes: frozenset[str] | None = None) -> AuthIdentity:
        return AuthIdentity(
            token_kind=None if scopes is None else "operator",
            scopes=scopes or frozenset(),
            account_id=self.account_id,
            tenant_id=self.tenant_id,
            role=Role.ADMIN if admin else Role.USER,
            platform="discord",
            platform_user_id="444444444444444444",
            is_admin=admin,
        )

    def copy_id(self) -> str:
        return next(id_ for id_, agent in self.state.agents.items() if agent["name"] == COPY)

    def archived(self, name: str) -> bool:
        return any(
            a["name"] == name and a.get("archived_at") is not None
            for a in self.state.agents.values()
        )


def _archiving(state: FakeMAState) -> Callable[[httpx.Request], httpx.Response]:
    """The agent fake, plus `POST /v1/agents/{id}/archive` stamping `archived_at`."""
    agents = make_fake_ma_handler(state)

    def handler(request: httpx.Request) -> httpx.Response:
        archive = re.fullmatch(r"/v1/agents/(?P<id>[^/]+)/archive", request.url.path)
        if request.method != "POST" or archive is None:
            return agents(request)
        agent = state.agents[archive["id"]]
        agent["archived_at"] = "2026-01-01T00:00:00Z"
        return httpx.Response(200, json=agent)

    return handler


async def _own_copy(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> tuple[_World, McpRuntime]:
    """ROOM read by its own copy of ``shared`` alone; ``shared`` answers in OTHER."""
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=OTHER),
            tenant_id=tenant.id,
            agent_name="shared",
            mode="agent",
        )
    state = FakeMAState()
    for agent_id, name in (("agent_shared", "shared"), ("agent_daimon", "daimon")):
        agent = ma_agent(id=agent_id, name=name, tenant_id=tenant.id)
        state.agents[agent.id] = agent.model_dump(mode="json")
    settings = MagicMock()
    settings.mcp.public_url = None
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=build_fake_anthropic(_archiving(state)),
        settings=settings,  # type: ignore[arg-type]
        deployment_default=DeploymentDefault(agent_name="daimon"),
    )
    world = _World(tenant.id, account.id, state)
    made = await _set_channel_rule_impl(
        runtime, world.auth(), channel_id=ROOM, readers="own", writers="own", copy_from="shared"
    )
    assert made.own_agent == COPY, made
    return world, runtime


async def test_a_closing_channels_copy_is_archived_with_its_rule_and_default(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    with pytest.raises(ToolError, match="still has a rule"):
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY)
    with pytest.raises(ToolError, match="made for another channel"):
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=OTHER)
    with pytest.raises(ToolError, match="Only an admin"):
        await _archive_channel_copy_impl(
            runtime, world.auth(admin=False), name=COPY, channel_id=ROOM
        )
    assert not world.archived(COPY), "a refusal archives nothing"

    copy_id = world.copy_id()
    key_id = uuid.uuid4()
    other_key_id = uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        for jti, agent_id in ((key_id, copy_id), (other_key_id, "agent_shared")):
            await create_mcp_token_row(
                session,
                jti=jti,
                account_id=world.account_id,
                tenant_id=world.tenant_id,
                agent_id=str(derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=agent_id)),
                label=None,
                created_at=datetime.now(UTC),
                purpose="coding",
            )
    done = await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
    assert (done.name, done.closed_channel_id) == (COPY, ROOM), done
    assert done.note == (
        "The copy is archived. Daimon keeps the rule and default if its check finds another "
        "agent using that name."
    )
    assert world.archived(COPY), "the copy is archived"
    async with committing_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
        _, channels = await list_propagations_for_tenant(session, tenant_id=world.tenant_id)
        copy_key = await get_mcp_token(session, jti=key_id)
        other_key = await get_mcp_token(session, jti=other_key_id)
    assert copy_key is not None and copy_key.revoked_at is not None
    assert other_key is not None and other_key.revoked_at is None
    assert COPY not in policy.agent_rules, "its rule is gone"
    assert policy.channel_rules == {ROOM: OWN}, "the channel keeps its rule, answering nothing"
    assert {row.channel_id: row.agent_name for row in channels} == {OTHER: "shared"}, (
        "its default is cleared, every other one kept"
    )


async def test_a_copy_daimon_stores_itself_is_archived(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Such a copy is made as the deployment operator, and archived as it too."""
    world, runtime = await _own_copy(committing_sessionmaker)
    store, scope = SelfHostedAgents(committing_sessionmaker), owned_scope(world.tenant_id, None)
    stored = await store.create(
        scope,
        AgentSpec(
            name="stored-copy",
            model=ModelRef(provider="selfhosted", id="z-ai/glm-5.2"),
            metadata={
                **build_metadata(tenant_id=world.tenant_id, name="stored-copy"),
                MA_METADATA_KEY_CHANNEL_COPY: ROOM,
            },
        ),
        key="stored-copy",
    )

    done = await _archive_channel_copy_impl(
        runtime, world.auth(), name="stored-copy", channel_id=ROOM
    )

    assert done.ma_agent_id == stored.ref.id
    assert (await store.retrieve(scope, stored.ref)).archived_at is not None
    assert not world.archived(COPY), "the channel's other copy stays"


async def test_archive_channel_copy_keeps_a_live_agents_shared_name(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    replacement = ma_agent(
        id="agent_replacement",
        name=COPY,
        tenant_id=world.tenant_id,
        metadata={MA_METADATA_KEY_NAME: "replacement"},
    )
    world.state.agents[replacement.id] = replacement.model_dump(mode="json")

    await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)

    assert world.archived(COPY)
    assert world.state.agents[replacement.id]["archived_at"] is None
    async with committing_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
        _, channels = await list_propagations_for_tenant(session, tenant_id=world.tenant_id)
    assert COPY in policy.agent_rules
    assert {row.channel_id: row.agent_name for row in channels}[ROOM] == COPY


async def test_a_channel_retires_only_its_own_copy(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    actor = ChannelActor(
        tenant_id=world.tenant_id,
        account_id=world.account_id,
        subject=Subject(is_admin=True, platform_user_id="444444444444444444", operator=True),
        surface="web",
    )

    async def retire(channel_id: str) -> None:
        await retire_channel_copy(
            runtime.client,
            committing_sessionmaker,
            actor,
            platform="discord",
            channel_id=channel_id,
            name=COPY,
            default=runtime.deployment_default,
        )

    with pytest.raises(ChannelCopyArchiveRefused) as refused:
        await retire(OTHER)
    assert refused.value.reason == "other_channel"
    assert not world.archived(COPY), "another channel's page archives nothing"

    await retire(ROOM)
    assert world.archived(COPY), "the channel's own copy is retired"


async def test_only_a_channel_copy_is_archived_and_never_a_default(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    with pytest.raises(ToolError, match="wasn't made as a channel's own copy"):
        await _archive_channel_copy_impl(runtime, world.auth(), name="shared")
    with pytest.raises(ToolError, match="wasn't made as a channel's own copy"):
        await _archive_channel_copy_impl(runtime, world.auth(), name="daimon")
    with pytest.raises(ToolError, match="no agent by that name"):
        await _archive_channel_copy_impl(runtime, world.auth(), name="missing")
    with pytest.raises(ToolError, match="list the agents again"):
        await _archive_channel_copy_impl(
            runtime, world.auth(), name=COPY, channel_id=ROOM, expected_ma_agent_id="agent_old"
        )
    assert not any(world.archived(n) for n in ("shared", "daimon", COPY))


async def test_a_copy_still_answering_elsewhere_is_refused(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=world.tenant_id, channel_id="333333333333333333"),
            tenant_id=world.tenant_id,
            agent_name=COPY,
            mode="agent",
        )
    with pytest.raises(ToolError, match="still a channel's default"):
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
    assert not world.archived(COPY)


async def test_a_copy_a_space_names_is_refused(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        await save_space_agents(session, tenant_id=world.tenant_id, agents={"Acme": COPY})
    with pytest.raises(ToolError) as refused:
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
    assert str(refused.value) == (
        "This agent can't be archived yet. It answers for the Space 'Acme'. "
        "Change the Space's agent first. Whoever runs Daimon can do that. Nothing was changed."
    )
    assert not world.archived(COPY)
    async with committing_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
    assert COPY in policy.agent_rules, "its rule stays"


async def _avatar_and_keys(
    sessions: async_sessionmaker[AsyncSession], world: _World, *agent_ids: str
) -> tuple[AvatarLink, dict[str, uuid.UUID]]:
    """The avatar that making the copy renders in the background, and a key of each agent."""

    async def rendered() -> AvatarLink | None:
        async with sessions() as session:
            return await get_agent_avatar(session, tenant_id=world.tenant_id, agent_name=COPY)

    async def is_rendered() -> bool:
        return await rendered() is not None

    assert await eventually(is_rendered)
    avatar = await rendered()
    assert avatar is not None
    keys = {agent_id: uuid.uuid4() for agent_id in agent_ids}
    async with sessions.begin() as session:
        for agent_id, jti in keys.items():
            await create_mcp_token_row(
                session,
                jti=jti,
                account_id=world.account_id,
                tenant_id=world.tenant_id,
                agent_id=str(derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=agent_id)),
                label=None,
                created_at=datetime.now(UTC),
                purpose="coding",
            )
    return avatar, keys


async def _working(
    sessions: async_sessionmaker[AsyncSession], keys: dict[str, uuid.UUID]
) -> set[str]:
    """The agents whose key is not revoked."""
    async with sessions() as session:
        rows = {agent_id: await get_mcp_token(session, jti=jti) for agent_id, jti in keys.items()}
    assert all(row is not None for row in rows.values()), "a key is revoked, never deleted"
    return {agent_id for agent_id, row in rows.items() if row and row.revoked_at is None}


async def _name_has(
    sessions: async_sessionmaker[AsyncSession], world: _World, avatar: AvatarLink
) -> tuple[dict[str, AgentRule], dict[str, str | None], bool]:
    """The agent rules, each channel's default, and whether the name still has `avatar`."""
    async with sessions() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
        _, channels = await list_propagations_for_tenant(session, tenant_id=world.tenant_id)
        now = await get_agent_avatar(session, tenant_id=world.tenant_id, agent_name=COPY)
    if now is not None:
        assert (now.token, now.sha256) == (avatar.token, avatar.sha256), "not another image"
    return policy.agent_rules, {r.channel_id: r.agent_name for r in channels}, now is not None


@pytest.mark.parametrize("newer", ["gone", "just made"])
async def test_a_copy_is_decided_on_the_lookup_after_the_last_read(
    committing_sessionmaker: async_sessionmaker[AsyncSession], newer: str
) -> None:
    """A newer namesake that is gone by the lookup leaves the copy answering, so it stays;
    one made by then answers instead, so the copy may go, and the newer one keeps what the
    name had."""
    world, runtime = await _own_copy(committing_sessionmaker)
    copy_id = world.copy_id()
    avatar, keys = await _avatar_and_keys(committing_sessionmaker, world, copy_id, "agent_newer")
    async with committing_sessionmaker.begin() as session:
        await save_space_agents(session, tenant_id=world.tenant_id, agents={"Acme": COPY})
    namesake = ma_agent(
        id="agent_newer",
        name=COPY,
        tenant_id=world.tenant_id,
        created_at=datetime(2100, 1, 1, tzinfo=UTC),
    ).model_dump(mode="json")
    steps: list[str] = []
    provider = _archiving(world.state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method != "GET":
            steps.append("archive")
            return provider(request)
        assert request.url.path == "/v1/agents"
        # The first list finds the copy, the second is the archive's own, the third the lookup,
        # the last what names are still used.
        lists = steps.count("list")
        there = lists == 1 if newer == "gone" else lists >= 2
        world.state.agents.pop("agent_newer", None)
        if there:
            world.state.agents["agent_newer"] = namesake
        steps.append("list")
        return provider(request)

    runtime = replace(runtime, client=build_fake_anthropic(respond))
    with record_steps(committing_sessionmaker, steps):
        archive = _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
        if newer == "gone":
            with pytest.raises(ToolError, match="It answers for the Space 'Acme'"):
                await archive
        else:
            await archive

    decided = [
        "list",
        "record read",
        "name lock",
        "list",
        "record read",
        "policy fence",
        "tenant row lock",
        "policy read",
        "tenant defaults read",
        "channel defaults read",
        "record read",
        "list",
    ]
    assert steps[: len(decided)] == decided
    assert steps[len(decided) :][:1] == ([] if newer == "gone" else ["archive"])
    assert bool(world.archived(COPY)) == (newer == "just made")
    if newer == "just made":
        assert world.state.agents["agent_newer"]["archived_at"] is None
    assert await _name_has(committing_sessionmaker, world, avatar) == (
        {COPY: AgentRule(runs_in=(ROOM,))},
        {ROOM: COPY, OTHER: "shared"},
        True,
    )
    assert await _working(committing_sessionmaker, keys) == (
        {copy_id, "agent_newer"} if newer == "gone" else {"agent_newer"}
    )


async def _archive_while_the_last_list_fails(
    sessions: async_sessionmaker[AsyncSession],
    *,
    namesake: bool,
    unusable: tuple[str, bytes] | None = None,
) -> tuple[dict[str, AgentRule], dict[str, str | None], bool]:
    """Archive the copy; the list after it fails, with a 500 or as an `unusable` success (its
    content type and body). With `namesake`, a newer agent of the same name is made while the
    archive runs. What the name has after that."""
    world, runtime = await _own_copy(sessions)
    copy_id = world.copy_id()
    avatar, keys = await _avatar_and_keys(sessions, world, copy_id, "agent_newer")
    provider = _archiving(world.state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and world.archived(COPY):
            if unusable is not None:
                content_type, body = unusable
                return httpx.Response(200, headers={"content-type": content_type}, content=body)
            return httpx.Response(
                500,
                headers={"x-should-retry": "false"},  # no backoff in a test
                json={"type": "error", "error": {"type": "api_error", "message": "boom"}},
            )
        if request.method == "POST" and namesake:
            newer = ma_agent(id="agent_newer", name=COPY, tenant_id=world.tenant_id)
            world.state.agents["agent_newer"] = newer.model_dump(mode="json")
        return provider(request)

    runtime = replace(runtime, client=build_fake_anthropic(respond))
    with capture_logs() as logs:
        done = await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)

    assert (done.name, done.ma_agent_id, done.closed_channel_id) == (COPY, copy_id, ROOM)
    said = ("event", "tenant_id", "ma_agent_id", "agent_names", "decided_from")
    assert [tuple(log.get(k) for k in said) for log in logs if log["log_level"] == "warning"] == [
        (
            "agent_ownership.list_after_archive_failed",
            str(world.tenant_id),
            copy_id,
            (COPY,),
            "the listing before the archive",
        )
    ]
    assert world.state.agents[copy_id]["archived_at"] is not None
    if namesake:
        assert world.state.agents["agent_newer"]["archived_at"] is None
    assert await _working(sessions, keys) == {"agent_newer"}
    return await _name_has(sessions, world, avatar)


@pytest.mark.parametrize(
    "unusable",  # synthetic
    [
        None,
        ("application/json", b'{"data": ['),
        ("text/html", b"<html></html>"),
        ("application/json", b"null"),
    ],
    ids=["error 500", "malformed JSON", "HTML", "null"],
)
async def test_a_copys_name_is_cleared_when_the_list_after_the_archive_fails(
    committing_sessionmaker: async_sessionmaker[AsyncSession], unusable: tuple[str, bytes] | None
) -> None:
    """The list before the archive decides: no other agent had the name."""
    left = await _archive_while_the_last_list_fails(
        committing_sessionmaker, namesake=False, unusable=unusable
    )
    assert left == ({}, {OTHER: "shared"}, False)


async def test_known_limit_a_namesake_made_during_an_archive_loses_its_rule_if_the_list_fails(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Not wanted, only accepted: nothing then shows that the newer agent exists. Keeping
    every name when the listing fails could leave a channel pointing at an archived agent when
    no replacement exists."""
    left = await _archive_while_the_last_list_fails(committing_sessionmaker, namesake=True)
    assert left == ({}, {OTHER: "shared"}, False)


@pytest.mark.parametrize(
    ("spaces", "lists"),
    [({}, 2), ({"Acme": None}, 2), ({"Acme": "shared"}, 3)],  # before the archive
    ids=["no Space", "a Space without an agent", "a Space with another agent"],
)
async def test_archiving_a_copy_asks_the_provider_only_for_the_names_spaces_hold(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    spaces: dict[str, str | None],
    lists: int,
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        await save_space_agents(session, tenant_id=world.tenant_id, agents=spaces)
    copy_id = world.copy_id()
    calls: list[tuple[str, str]] = []
    provider = _archiving(world.state)

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        return provider(request)

    runtime = replace(runtime, client=build_fake_anthropic(respond))
    await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)

    assert calls == [
        *[("GET", "/v1/agents")] * lists,
        ("POST", f"/v1/agents/{copy_id}/archive"),
        ("GET", "/v1/agents"),  # which names are still used
    ]


async def test_a_copy_stays_while_the_access_settings_cannot_be_read(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        await save_unreadable_policy(session, tenant_id=world.tenant_id)
    calls: list[tuple[str, str]] = []
    provider = _archiving(world.state)

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        return provider(request)

    runtime = replace(runtime, client=build_fake_anthropic(respond))
    with pytest.raises(ToolError) as refused:
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)

    assert str(refused.value) == (
        "The access settings here could not be read, so nothing was changed. "
        "Ask an admin to check them."
    )
    assert calls == [("GET", "/v1/agents")] * 2, "both lists come before the settings are read"


async def test_a_copy_made_the_workspace_default_is_refused(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as session:
        await set_fields(
            session,
            scope=TenantScopeRef(tenant_id=world.tenant_id),
            tenant_id=world.tenant_id,
            agent_name=COPY,
            mode="agent",
        )
    with pytest.raises(ToolError, match="default for everyone here"):
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
    assert not world.archived(COPY)


async def test_an_operator_token_archives_only_with_agents_archive(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)
    without = world.auth(scopes=frozenset({"channels:write"}))
    with pytest.raises(ToolError, match="does not have the agents:archive scope"):
        await _archive_channel_copy_impl(runtime, without, name=COPY, channel_id=ROOM)
    assert not world.archived(COPY)

    scoped = world.auth(scopes=frozenset({"agents:archive"}))
    await _archive_channel_copy_impl(runtime, scoped, name=COPY, channel_id=ROOM)
    assert world.archived(COPY)


async def test_an_upstream_failure_changes_nothing(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    world, runtime = await _own_copy(committing_sessionmaker)

    async def failing(*_args: object, **_kwargs: object) -> object:
        raise anthropic.APIStatusError(
            "boom", response=httpx.Response(500, request=httpx.Request("POST", "/")), body=None
        )

    monkeypatch.setattr(runtime.client.beta.agents, "archive", failing)
    with pytest.raises(ToolError, match="failed upstream"):
        await _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
    async with committing_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
    assert policy.agent_rules == {COPY: AgentRule(runs_in=(ROOM,))}, (
        "the rule stays with the live copy"
    )


async def test_archiving_a_copy_waits_out_a_held_policy_fence(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A channel tidy holds the shared policy fence: the archive waits, then drops the rule.

    Taking the fence only at the policy write, after the agent was archived,
    left the copy archived with its rule when the fence was busy.
    """
    world, runtime = await _own_copy(committing_sessionmaker)
    async with committing_sessionmaker.begin() as holder:
        await holder.execute(
            text(
                "SELECT pg_advisory_xact_lock_shared("
                "hashtextextended(current_schema() || ':' || :key, 0))"
            ),
            {"key": access_policy._policy_write_key(world.tenant_id)},  # pyright: ignore[reportPrivateUsage]
        )
        archiver = asyncio.create_task(
            _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM)
        )
        await asyncio.sleep(0.3)
        assert not archiver.done(), "the archive must wait for the fence, not fail as busy"
        assert not world.archived(COPY), "nothing is archived before the fence is held"
    done = await asyncio.wait_for(archiver, 10)
    assert done.name == COPY, done
    async with committing_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
    assert world.archived(COPY) and COPY not in policy.agent_rules, "archived, rule dropped"


@pytest.mark.parametrize("meets", [change_during_rename, rename_during_change])
async def test_a_copy_archived_while_an_agent_is_renamed_goes_with_its_rule(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    meets: Callable[..., Awaitable[object]],
) -> None:
    """Either one first: the copy's own rule goes, the renamed agent's stays under its new name."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    world, runtime = await _own_copy(sessions)

    done = await meets(
        sessions,
        world.tenant_id,
        lambda: _archive_channel_copy_impl(runtime, world.auth(), name=COPY, channel_id=ROOM),
    )

    assert isinstance(done, ArchiveChannelCopyResult), done
    assert world.archived(COPY)
    async with sessions() as session:
        _, channels = await list_propagations_for_tenant(session, tenant_id=world.tenant_id)
    kept = TenantAccessPolicy(channel_rules={ROOM: OWN}, agent_rules=ASSISTANT)
    written = "the copy's rule, helper's rule, the rename, the archive"
    assert await stored_policy(sessions, world.tenant_id) == (kept, 4), written
    assert {row.channel_id: row.agent_name for row in channels} == {
        OTHER: "shared",
        "C-far": "assistant",
    }
