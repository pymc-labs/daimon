"""`/api/agents/{id}/keys` and `/coding-keys`: names only, write-only values, one-time tokens."""

from __future__ import annotations

import datetime as dt
import uuid

import pytest
from daimon.core.agent_editing import AgentEditDeps
from daimon.core.coding_key_connect import claim_coding_key
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_SETUP_HIDDEN
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import web_audit
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.spaces import workspace_space_id
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN, Agents, agent_client, agent_people, make_admin, sign_in_token

_VALUE = "s3cret-value-123"
_MCP = {
    "public_url": "https://mcp.example.com/mcp",
    "jwt_secret": "x" * 40,
}


def _settings() -> Settings:
    db = {"url": "postgresql+asyncpg://u:p@h/db"}
    return Settings(_env_file=None, database=db, mcp=_MCP)  # pyright: ignore[reportCallIssue, reportArgumentType]


async def test_an_owner_adds_replaces_and_removes_a_key_without_the_value_coming_back(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        added = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE}, headers=OWN
        )
        replaced = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE + "2"}, headers=OWN
        )
        listed = await client.get("/api/agents/ag_w/keys")
        removed = await client.delete("/api/agents/ag_w/keys/SERVICE_API_KEY", headers=OWN)
        gone = await client.get("/api/agents/ag_w/keys")
    assert added.status_code == 200 and replaced.status_code == 200, added.text + replaced.text
    assert [k["key"] for k in listed.json()] == ["SERVICE_API_KEY"], "the name is listed"
    for body in (added.text, replaced.text, listed.text):
        assert _VALUE not in body, "a value never comes back"
    assert removed.json() == {"removed": True}, "the removal says the key was there"
    assert gone.json() == [], "nothing is left"
    async with db_session_factory() as session:
        actions = [
            r.action for r in await web_audit.list_recent(session, tenant_id=owner.tenant_id)
        ]
        stored = await list_agent_files(
            session,
            tenant_id=owner.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w"),
        )
    assert actions.count("Set agent key") == 2 and "Removed agent key" in actions, (
        "each change is in the audit trail"
    )
    assert stored == [], "the key is deleted from the store"


@pytest.mark.parametrize("spaces", [None, "off", "shadow"], ids=["unset", "off", "report only"])
async def test_below_spaces_on_the_key_routes_answer_exactly_as_before(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    spaces: str | None,
) -> None:
    """Spaces Off or Report only, every key route answers in its old shape: no version, no
    Space and no note, not even as nulls, and nowhere to choose."""
    agents, owner, _other = await agent_people(db_session)
    if spaces is not None:
        async with db_session_factory.begin() as session:
            await set_feature_value(
                session,
                tenant_id=owner.tenant_id,
                target=FeatureTarget("workspace"),
                key="spaces",
                value=spaces,
                set_by=None,
                surface="cli",
            )
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        added = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE}, headers=OWN
        )
        replaced = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE + "2"}, headers=OWN
        )
        listed = await client.get("/api/agents/ag_w/keys")
        places = await client.get("/api/agents/ag_w/key-spaces")
        removed = await client.delete("/api/agents/ag_w/keys/SERVICE_API_KEY", headers=OWN)
    for answer in (added.json(), replaced.json(), *listed.json()):
        assert sorted(answer) == ["key", "updated_at"], answer
    assert [k["key"] for k in listed.json()] == ["SERVICE_API_KEY"]
    assert places.json() == [] and removed.json() == {"removed": True}


async def test_spaces_on_a_removal_names_the_version_it_listed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spaces On, a page that loaded before a key was replaced cannot remove the
    replacement: a removal without the listed version, or with an old one, is refused and
    the replacement stays; with the version listed now, it goes."""
    from daimon.core import place_audience

    async def no_raw_facts(*_a: object, **_k: object) -> None:
        return None

    # An open workspace decides from its policy alone. The chat app's raw facts are read in
    # a read-only transaction of their own, a setting this suite's one shared connection
    # would keep for the writes after it.
    monkeypatch.setattr(place_audience, "read_raw_facts", no_raw_facts)
    agents, owner, _other = await agent_people(db_session)
    async with db_session_factory.begin() as session:
        await set_feature_value(
            session,
            tenant_id=owner.tenant_id,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="on",
            set_by=None,
            surface="cli",
        )
        # A workspace that names no Space: its one Space holds the keys saved on the page.
        await session.execute(
            text(
                "INSERT INTO spaces (id, tenant_id, kind, label) VALUES (:id, :t, 'workspace', 'workspace') ON CONFLICT DO NOTHING"
            ),
            {"id": workspace_space_id(owner.tenant_id), "t": owner.tenant_id},
        )
    token = await sign_in_token(db_session_factory, owner)
    url = "/api/agents/ag_w/keys/SERVICE_API_KEY"
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        added = await client.put(url, json={"value": _VALUE}, headers=OWN)
        [first] = (await client.get("/api/agents/ag_w/keys")).json()
        replaced = await client.put(
            url, json={"value": _VALUE + "2", "version": first["version"]}, headers=OWN
        )
        [second] = (await client.get("/api/agents/ag_w/keys")).json()
        unversioned = await client.delete(url, headers=OWN)
        old = await client.delete(url, params={"version": first["version"]}, headers=OWN)
        [kept] = (await client.get("/api/agents/ag_w/keys")).json()
        removed = await client.delete(url, params={"version": second["version"]}, headers=OWN)
        gone = await client.get("/api/agents/ag_w/keys")
    assert added.status_code == 200 and replaced.status_code == 200, added.text + replaced.text
    assert second["version"] != first["version"], "the replacement is a new version"
    assert (unversioned.status_code, old.status_code) == (409, 409), unversioned.text + old.text
    assert unversioned.json()["detail"] == (
        "SERVICE_API_KEY changed, or this page is out of date. Reload and try again."
    )
    assert kept["version"] == second["version"], "the replacement is untouched"
    assert removed.json() == {"removed": True} and gone.json() == []


async def test_a_value_never_reaches_the_audit_trail(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE}, headers=OWN
        )
    async with db_session_factory() as session:
        rows = await web_audit.list_recent(session, tenant_id=owner.tenant_id)
    assert all(_VALUE not in f"{r.detail} {r.target}" for r in rows), "no value in any row"
    assert rows[0].target == "helper" and rows[0].detail == "SERVICE_API_KEY", (
        "the row names the agent and the key"
    )


async def test_a_member_who_does_not_own_the_agent_has_no_keys(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        listed = await client.get("/api/agents/ag_w/keys")
        put = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": _VALUE}, headers=OWN
        )
        gone = await client.delete("/api/agents/ag_w/keys/SERVICE_API_KEY", headers=OWN)
    assert (listed.status_code, put.status_code, gone.status_code) == (403, 403, 403), (
        "keys are for the owner and admins"
    )


async def test_a_bad_name_or_a_member_only_name_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        reserved = await client.put(
            "/api/agents/ag_w/keys/LD_PRELOAD", json={"value": "x"}, headers=OWN
        )
        plain = await client.put(
            "/api/agents/ag_w/keys/REGION_NAME", json={"value": "x"}, headers=OWN
        )
        empty = await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": "  "}, headers=OWN
        )
    assert reserved.status_code == 422 and "reserved" in reserved.json()["detail"], reserved.text
    assert plain.status_code == 422, "a member may only add secret-looking names"
    assert empty.status_code == 422, "an empty value is refused"


async def test_an_admin_sets_a_name_a_member_cannot(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    await make_admin(db_session_factory, other)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        put = await client.put(
            "/api/agents/ag_w/keys/REGION_NAME", json={"value": "eu-west-1"}, headers=OWN
        )
        listed = await client.get("/api/agents/ag_w/keys")
    assert put.status_code == 200, put.text
    assert [k["key"] for k in listed.json()] == ["REGION_NAME"], "an admin sees the keys"


async def test_an_owner_makes_lists_and_revokes_a_coding_key_and_sees_the_token_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings()
    ) as client:
        minted = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
        listed = await client.get("/api/agents/ag_w/coding-keys")
        key_id = minted.json()["id"]
        revoked = await client.delete(f"/api/agents/ag_w/coding-keys/{key_id}", headers=OWN)
        after = await client.get("/api/agents/ag_w/coding-keys")
        again = await client.delete(f"/api/agents/ag_w/coding-keys/{key_id}", headers=OWN)
    body = minted.json()
    assert minted.status_code == 200, minted.text
    assert body["url"] == "https://mcp.example.com/mcp", "the answer names the server"
    assert body["token"] not in listed.text, "a listing never carries the token"
    assert [k["id"] for k in listed.json()] == [key_id], "the key is listed"
    assert listed.json()[0]["creator"] == "Test Person" and listed.json()[0]["mine"] is True, (
        "the maker is named"
    )
    assert listed.json()[0]["client"] == "token", "a key made on screen is a token key"
    assert revoked.status_code == 204 and after.json() == [], "revoking removes it"
    assert again.status_code == 404, "a revoked key is gone"
    async with db_session_factory() as session:
        actions = [
            r.action for r in await web_audit.list_recent(session, tenant_id=owner.tenant_id)
        ]
    assert "Created coding key" in actions and "Revoked coding key" in actions, (
        "both changes are audited"
    )


async def test_a_coding_key_is_made_only_for_who_it_would_work_for(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    await make_admin(db_session_factory, other)
    other_token = await sign_in_token(db_session_factory, other)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, other_token, settings=_settings()
    ) as client:
        refused = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
    assert refused.status_code == 403, (
        "a workspace admin whose account is not a server admin and who does not own the "
        "agent would be turned away by the verifier, so no key is made"
    )
    async with db_session_factory.begin() as db:
        await db.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": other.account_id}
        )
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, other_token, settings=_settings()
    ) as client:
        allowed = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
    assert allowed.status_code == 200, "a stored admin passes the verifier's rule"


async def test_coding_keys_need_the_install_to_be_set_up(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        minted = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
    assert minted.status_code == 503, "without a public address and signing secret there is no key"


async def test_a_member_sees_no_coding_keys_and_revokes_none(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    owner_token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, owner_token, settings=_settings()
    ) as client:
        key_id = (await client.post("/api/agents/ag_w/coding-keys", headers=OWN)).json()["id"]
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        listed = await client.get("/api/agents/ag_w/coding-keys")
        revoked = await client.delete(f"/api/agents/ag_w/coding-keys/{key_id}", headers=OWN)
        minted = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
    assert listed.status_code == 403, "someone who is not an owner may not list them"
    assert revoked.status_code == 404, "and cannot revoke the owner's key"
    assert minted.status_code in (403, 503), "and cannot make one"
    assert uuid.UUID(key_id), "the key id is a uuid"


async def test_an_owner_of_a_hidden_setup_copy_cannot_make_or_list_coding_keys(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    agents.agent.metadata[MA_METADATA_KEY_SETUP_HIDDEN] = "true"
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings()
    ) as client:
        minted = await client.post("/api/agents/ag_w/coding-keys", headers=OWN)
        listed = await client.get("/api/agents/ag_w/coding-keys")
    assert (minted.status_code, listed.status_code) == (403, 403), "the setup is hidden from them"


def _edit_deps(agents: Agents, factory: async_sessionmaker[AsyncSession]) -> AgentEditDeps:
    """What the claim route holds, over the same fake agents the web app sees."""
    return AgentEditDeps(
        client=build_fake_anthropic(agents.router.dispatch),
        session_factory=factory,
        public_url="https://mcp.example.com/mcp",
    )


def _code(prompt: str) -> str:
    return prompt.split("code=")[1].split()[0].strip("`'\"")


async def test_an_owner_connects_a_coding_tool_with_a_prompt_and_sees_it_connect(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings()
    ) as client:
        made = await client.post("/api/agents/ag_w/coding-keys/connect", headers=OWN)
        batch = made.json()["batch"]
        waiting = await client.get(f"/api/agents/ag_w/coding-keys/connect/{batch}")
        prompts = {p["id"]: p for p in made.json()["prompts"]}
        key = await claim_coding_key(
            _edit_deps(agents, db_session_factory),
            code=_code(prompts["cursor"]["prompt"]),
            secret=("x" * 40).encode(),
            now=dt.datetime.fromisoformat(made.json()["expires_at"]) - dt.timedelta(minutes=5),
        )
        done = await client.get(f"/api/agents/ag_w/coding-keys/connect/{batch}")
        listed = await client.get("/api/agents/ag_w/coding-keys")
    assert made.status_code == 200, made.text
    assert list(prompts) == ["claude-code", "codex", "cursor", "pi", "mcp"], "one prompt per tool"
    assert prompts["mcp"]["name"] == "Other MCP", "the generic tool's name"
    assert "https://mcp.example.com/coding-keys/claim" in prompts["codex"]["prompt"], (
        "the prompt points at the claim route"
    )
    assert key is not None and key not in made.text, "a prompt never holds a key"
    assert waiting.json() == {"connected": False, "client": None}, "nothing claimed yet"
    assert done.json() == {"connected": True, "client": "cursor"}, "the claim shows with its tool"
    assert [k["client"] for k in listed.json()] == ["cursor"], "the list shows the tool"


async def test_connecting_refuses_a_non_owner_and_a_batch_that_is_not_the_callers(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    owner_token = await sign_in_token(db_session_factory, owner)
    other_token = await sign_in_token(db_session_factory, other)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, owner_token, settings=_settings()
    ) as client:
        batch = (await client.post("/api/agents/ag_w/coding-keys/connect", headers=OWN)).json()[
            "batch"
        ]
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, other_token, settings=_settings()
    ) as client:
        refused = await client.post("/api/agents/ag_w/coding-keys/connect", headers=OWN)
        peek = await client.get(f"/api/agents/ag_w/coding-keys/connect/{batch}")
    assert refused.status_code == 403, "a member who is not an owner cannot make codes"
    assert peek.status_code == 403, "someone else's batch is not theirs to read"


async def test_a_new_prompt_batch_can_replace_the_previous_one(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings()
    ) as client:
        first = (await client.post("/api/agents/ag_w/coding-keys/connect", headers=OWN)).json()
        second = await client.post(
            "/api/agents/ag_w/coding-keys/connect",
            json={"replaces": first["batch"]},
            headers=OWN,
        )
        gone = await client.get(f"/api/agents/ag_w/coding-keys/connect/{first['batch']}")
    assert second.status_code == 200, second.text
    stale = await claim_coding_key(
        _edit_deps(agents, db_session_factory),
        code=_code(first["prompts"][0]["prompt"]),
        secret=("x" * 40).encode(),
        now=dt.datetime.fromisoformat(first["expires_at"]) - dt.timedelta(minutes=5),
    )
    assert stale is None, "the replaced batch's codes are dead"
    assert gone.json() == {"connected": False, "client": None}, "a dead batch is not connected"
