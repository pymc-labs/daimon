"""What an agent is given from a connection, and when it is given nothing."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections import agents, keys, requests
from daimon.core.connections.model import NOT_YOURS, RETRY_AFTER, Actor, Done, Refused
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_mcp_credentials as credentials
from daimon.core.stores import connections as store
from daimon.core.stores.connections import Changes, ConnectionRow, ToolNote

from .conftest import AGENT_ID, NOW, World


async def _given(world: World, *, sign_in: str = "none") -> ConnectionRow:
    done = await requests.add(
        world.deps,
        world.member,
        name="Docs",
        url="https://docs.example.com/mcp",
        sign_in=sign_in,  # type: ignore[arg-type]
    )
    assert isinstance(done, Done) and done.connection is not None
    return done.connection


def _configs(world: World) -> tuple[dict[str, Any], dict[str, str]]:
    """The agent's toolset for the connection: its default and the tools turned on."""
    toolset = next(
        t for t in world.state.agents[AGENT_ID]["tools"] if t.get("mcp_server_name") == "docs"
    )
    on = {c["name"]: c["permission_policy"]["type"] for c in toolset["configs"] if c["enabled"]}
    return toolset["default_config"], on


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ("reads", {"look": "always_allow"}),
        ("ask", {"look": "always_allow", "edit": "always_ask"}),
        ("allowed", {"look": "always_allow", "edit": "always_allow"}),
    ],
)
async def test_sync_gives_an_agent_only_what_the_review_and_changes_setting_allow(
    world: World, changes: Changes, expected: dict[str, str]
) -> None:
    conn = await _given(world)
    sm, tenant = world.deps.sessions, conn.tenant_id
    async with sm.begin() as session:
        notes = [ToolNote(n, f"d-{n}", k, {}) for n, k in (("look", "read"), ("edit", "change"))]
        notes += [ToolNote("gone", "d", "read", {}), ToolNote("new", "d", "read", {})]
        await store.note_tools(session, tenant_id=tenant, connection_id=conn.id, listed=notes)
        for name, state, kind in (
            ("look", "approved", "read"),
            ("edit", "approved", "change"),
            ("gone", "off", None),
        ):
            await store.set_tool(
                session, tenant_id=tenant, connection_id=conn.id, name=name,
                state=state, kind=kind, by=world.admin.person.account_id, now=world.deps.clock(),
            )  # type: ignore[arg-type]  # fmt: skip
        await store.set_changes(session, tenant_id=tenant, connection_id=conn.id, changes=changes)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)

    default, on = _configs(world)
    assert default["enabled"] is False, "a tool nobody reviewed stays off"
    assert on == expected, (
        "a read is allowed, a change follows the setting, off and waiting stay off"
    )

    assert isinstance(await requests.pause(world.deps, world.member, conn.id), Done)
    assert _configs(world)[1] == {}, "a paused connection gives an agent nothing"
    await requests.resume(world.deps, world.member, conn.id)
    assert _configs(world)[1] == expected


async def test_a_harness_agent_is_refused(world: World) -> None:
    conn = await _given(world)
    harness = await agents.give(world.deps, world.admin, conn.id, "sh_agent_1")
    assert harness == Refused("This agent cannot be given connections yet. Choose another agent.")


async def test_only_the_adder_or_an_admin_gives_a_connection_to_an_agent(world: World) -> None:
    conn = await _given(world)
    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done)
    refused = await agents.give(world.deps, world.other_member, conn.id, AGENT_ID)
    assert refused == Refused(NOT_YOURS), "reaching it is not enough"
    assert world.state.agents[AGENT_ID]["mcp_servers"] == []
    assert isinstance(await agents.give(world.deps, world.admin, conn.id, AGENT_ID), Done)


async def test_a_refused_give_leaves_the_agent_as_it_was(world: World) -> None:
    conn = await _given(world, sign_in="key")
    assert isinstance(await keys.set_key(world.deps, world.member, conn.id, "s3cret"), Done)
    agent_uuid = derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=AGENT_ID)
    async with world.deps.sessions.begin() as session:
        await credentials.upsert_credential(
            session,
            tenant_id=conn.tenant_id,
            agent_id=agent_uuid,
            mcp_server_url=conn.url,
            encrypted_token=b"held",
        )

    refused = await agents.give(world.deps, world.member, conn.id, AGENT_ID)
    assert isinstance(refused, Refused) and refused.text.endswith("Ask an admin.")
    assert world.state.agents[AGENT_ID]["mcp_servers"] == [], "the agent keeps no server"
    async with world.deps.sessions() as session:
        listed = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert listed == [], "and nothing records the give"

    assert isinstance(await agents.give(world.deps, world.admin, conn.id, AGENT_ID), Done)


async def test_a_give_says_when_no_tool_is_approved_yet(world: World) -> None:
    conn = await _given(world)
    first = await agents.give(world.deps, world.member, conn.id, AGENT_ID)
    assert isinstance(first, Done) and first.text == (
        "Docs is given to the agent. Its tools stay off until an admin approves them."
    )
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("look", "d", "read", {})],
        )  # fmt: skip
        await store.set_tool(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, name="look",
            state="approved", kind="read", by=world.admin.person.account_id, now=NOW,
        )  # fmt: skip
    again = await agents.give(world.deps, world.member, conn.id, AGENT_ID)
    assert isinstance(again, Done) and again.text == "Docs is given to the agent."


async def test_a_signed_connection_is_given_only_where_the_entry_already_allows_the_agent(
    world: World,
) -> None:
    def entry(name: str, agents_allowed: tuple[str, ...]) -> SignedIdentityServer:
        return SignedIdentityServer(
            name=name, url=f"https://{name}.example.com/mcp", issuer="daimon",
            audience=f"https://{name}.example.com", direct_calls=True, agents=agents_allowed,
        )  # fmt: skip

    admin = Actor(dataclasses.replace(world.admin.person, workspace_id="g-1"), admin=True)
    deps = dataclasses.replace(
        world.deps,
        identity=McpIdentitySettings(
            servers=[entry("closed", ("other",)), entry("ledger", ("helper",))]
        ),
    )
    for name, ok in (("closed", False), ("ledger", True)):
        added = await requests.add(
            deps, admin, name=name, url="", sign_in="signed", signed_server=name
        )
        assert isinstance(added, Done) and added.connection is not None
        outcome = await agents.give(deps, admin, added.connection.id, AGENT_ID)
        assert isinstance(outcome, Done) is ok, outcome
    servers = world.state.agents[AGENT_ID]["mcp_servers"]
    assert [s["url"] for s in servers] == ["https://daimon.example.com/mcp-identity/ledger"], (
        "the agent gets the address agents use, never the operator's own"
    )


async def test_a_connection_under_a_name_later_kept_for_a_door_is_not_given(world: World) -> None:
    conn = await _given(world)
    door = {
        "name": conn.key, "url": "https://ledger.example.com/mcp", "issuer": "daimon",
        "audience": conn.key, "agents": ["helper"], "workspaces": ["discord:g-1"],
        "door": {"tools": [["summary", "read"]]},
    }  # fmt: skip
    deps = dataclasses.replace(world.deps, identity=McpIdentitySettings(servers=[door]))  # pyright: ignore[reportArgumentType]
    refused = await agents.give(deps, world.member, conn.id, AGENT_ID)
    assert refused == Refused("This connection isn’t ready yet. Nothing was changed.")
    assert not world.state.agents[AGENT_ID].get("mcp_servers"), "the agent is unchanged"


async def test_a_shared_key_is_stored_sealed_and_copied_to_agents(world: World) -> None:
    conn = await _given(world, sign_in="key")
    refused = await agents.give(world.deps, world.member, conn.id, AGENT_ID)
    assert isinstance(refused, Refused), "no key is saved yet"

    assert isinstance(
        await keys.set_key(world.deps, world.other_member, conn.id, "s3cret"), Refused
    )
    assert isinstance(await keys.set_key(world.deps, world.member, conn.id, "s3cret"), Done)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)
    assert isinstance(await keys.set_key(world.deps, world.admin, conn.id, "rotated"), Done)

    async with world.deps.sessions() as session:
        stored = await store.get_connection(
            session, tenant_id=conn.tenant_id, connection_id=conn.id
        )
        copies = await credentials.list_credentials(
            session,
            tenant_id=conn.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=AGENT_ID),
        )
    assert stored is not None and stored.key_ciphertext is not None
    assert b"rotated" not in stored.key_ciphertext, "the key is stored sealed"
    assert [decrypt_token(world.deps.fernet, c.encrypted_token) for c in copies] == ["rotated"]


async def test_a_connection_removed_while_it_is_given_is_not_left_on_the_agent(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _given(world)
    attach = agents._attach  # pyright: ignore[reportPrivateUsage]

    async def attach_then_remove(*args: Any, **kwargs: Any) -> Refused | None:
        refused = await attach(*args, **kwargs)
        async with world.deps.sessions.begin() as session:
            await store.delete_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return refused

    monkeypatch.setattr(agents, "_attach", attach_then_remove)

    outcome = await agents.give(world.deps, world.member, conn.id, AGENT_ID)

    assert outcome == Refused(agents.GONE)
    assert world.state.agents[AGENT_ID]["mcp_servers"] == [], "the server is taken off again"


@pytest.mark.parametrize("sign_in", ["none", "key", "person"])
async def test_taking_a_connection_takes_the_agents_saved_sign_in_for_it(
    world: World, sign_in: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_copies(*_args: object, **_kwargs: object) -> tuple[str, ...]:
        return ()  # the fake provider keeps no vaults

    monkeypatch.setattr(agents, "forget_mirrored_mcp_token", no_copies)
    conn = await _given(world, sign_in=sign_in)
    if sign_in == "key":
        assert isinstance(await keys.set_key(world.deps, world.member, conn.id, "s3cret"), Done)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)
    agent_uuid = derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=AGENT_ID)
    async with world.deps.sessions.begin() as session:
        await credentials.upsert_credential(
            session, tenant_id=conn.tenant_id, agent_id=agent_uuid,
            mcp_server_url=conn.url, encrypted_token=b"old",
        )  # fmt: skip

    taken = await agents.take(world.deps, world.member, conn.id, AGENT_ID)

    assert isinstance(taken, Done) and taken.notice == ""
    async with world.deps.sessions() as session:
        left = await credentials.list_credentials(
            session, tenant_id=conn.tenant_id, agent_id=agent_uuid
        )
        held = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert not left, "a later give cannot reuse an old sign-in"
    assert held == [] and world.state.agents[AGENT_ID]["mcp_servers"] == []


async def test_an_agent_holding_a_connection_refuses_edits_to_that_server(world: World) -> None:
    conn = await _given(world)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)
    tenant = conn.tenant_id

    async def refusal(*servers: str) -> str | None:
        return await agents.held_refusal(world.deps.sessions, tenant, AGENT_ID, set(servers))

    assert (
        await refusal("docs") == "Docs is a connection. Take the connection from the agent instead."
    )
    assert await refusal("other") is None and await refusal() is None
    assert await agents.held_refusal(world.deps.sessions, tenant, AGENT_ID, None) is not None
    assert await agents.held_refusal(world.deps.sessions, tenant, "agent_other", None) is None


async def test_a_failed_update_is_due_again_and_the_round_updates_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _given(world)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)
    attach, down = agents._attach, True

    async def flaky(*args: Any, **kwargs: Any) -> Refused | None:
        if down:
            raise RuntimeError("the provider is down")
        return await attach(*args, **kwargs)

    async def due() -> Any:
        async with world.deps.sessions() as session:
            held = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return held[0].sync_due_at

    monkeypatch.setattr(agents, "_attach", flaky)
    assert await agents.sync(world.deps, conn.tenant_id, conn.id) == (AGENT_ID,)
    assert await due() == NOW + RETRY_AFTER
    assert await agents.retry_unsynced(world.deps, platform="discord", now=NOW) == 0

    down = False
    later = NOW + RETRY_AFTER
    assert await agents.retry_unsynced(world.deps, platform="discord", now=later) == 1
    assert await due() is None, "a good update clears it"
    assert await agents.retry_unsynced(world.deps, platform="discord", now=later) == 0
