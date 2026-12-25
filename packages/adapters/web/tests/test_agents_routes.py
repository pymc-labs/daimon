"""`/api/agents`: what each person reads, and a draft from edit to apply."""

from __future__ import annotations

import re
import uuid
from datetime import timedelta

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import agent_changes, agent_editing, agent_skill_files
from daimon.core.agent_editing import AgentEditError
from daimon.core.agent_mcp_credentials import METADATA_VERSION_KEY
from daimon.core.config import DoorServer, McpIdentitySettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import relay_url as signed_server_url
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL
from daimon.core.scope import ChannelScopeRef
from daimon.core.specs import AgentSpec
from daimon.core.stores import agent_mcp_credentials as credentials_store
from daimon.core.stores import platform_names
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_usage_event
from daimon.testing.ma_models import ma_agent
from daimon.testing.mcp_sign_ins import SignInVaults
from mux.testing.drivers.anthropic.ma import json_body
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import NOW, provider_choice
from .agent_support import OWN as _OWN
from .agent_support import Agents as _Agents
from .agent_support import agent_client as _client
from .agent_support import agent_people as _people
from .agent_support import make_admin as _admin
from .agent_support import sign_in_token as _token


async def test_a_member_reads_the_agent_without_its_prompt(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await _people(db_session)
    token = await _token(db_session_factory, other)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        roster = await client.get("/api/agents")
        agent = await client.get("/api/agents/ag_w")
        refused = await client.patch(
            "/api/agents/ag_w/draft",
            json={"base_version": 3, "config": agent.json()},
            headers=_OWN,
        )
        read_draft = await client.get("/api/agents/ag_w/draft")
        drop_draft = await client.delete("/api/agents/ag_w/draft", headers=_OWN)
    assert roster.status_code == 200, roster.text
    assert (read_draft.status_code, drop_draft.status_code) == (403, 403), (
        "a member who cannot edit the agent cannot read or discard a draft of it either"
    )
    assert [row["id"] for row in roster.json()] == ["ag_w"], "the roster lists the agent"
    assert roster.json()[0]["owner"]["name"] == "Test Person", "the owner is named"
    body = agent.json()
    assert body["system"] is None and body["can_edit"] is False, "a member only reads"
    assert body["nodes"] == [], "no connection node is configured"
    assert "data_access" not in body, "the agent carries no app vocabulary"
    assert refused.status_code == 403, "a member who does not own it cannot draft"


async def test_spend_covers_the_last_30_days_not_the_calendar_month(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    tenant = await get_tenant(db_session, owner.tenant_id)
    for days, session_id in ((20, "sess_recent"), (40, "sess_old")):
        await make_usage_event(
            db_session, tenant=tenant, agent_id="ag_w", managed_session_id=session_id
        )
        await db_session.execute(
            text("update usage_events set occurred_at = :at where managed_session_id = :s"),
            {"at": NOW - timedelta(days=days), "s": session_id},
        )
    await db_session.commit()
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        roster = (await client.get("/api/agents")).json()
        agent = (await client.get("/api/agents/ag_w")).json()
    recent = roster[0]["spend_usd"]
    assert recent > 0, "spend from last month but within 30 days counts"
    assert agent["spend_usd"] == recent, "the card and the list show the same window"


async def test_the_owner_drafts_applies_and_sees_history(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        assert config["system"] == "Be brief.", "the owner reads the prompt"
        config["system"] = "Be thorough."
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        assert draft.status_code == 200, draft.text
        assert [c["key"] for c in draft.json()["changes"]] == ["system"], "one change"
        roster = (await client.get("/api/agents")).json()
        assert roster[0]["draft_changes"] == 1, "the roster counts the draft"

        applied = await client.post(
            "/api/agents/ag_w/apply", json={"note": "Wordier"}, headers=_OWN
        )
        assert applied.status_code == 200, applied.text
        assert applied.json()["version"] == 4, "apply answers with the new version"
        assert (await client.get("/api/agents/ag_w/draft")).json() is None, "the draft is gone"
        history = (await client.get("/api/agents/ag_w/versions")).json()
        again = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
    assert [(v["version"], v["note"]) for v in history] == [(4, "Wordier"), (3, None)], (
        "history lists the applied version over its base"
    )
    assert history[0]["by"]["name"] == "Test Person", "the author is named"
    assert again.status_code == 409 and again.json()["detail"] == "Nothing to apply"


async def test_applying_another_workspaces_skill_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    agents.skills = [
        {
            "id": skill_id,
            "type": "skill",
            "display_title": title,
            "latest_version": "7",
            "source": "custom",
            "created_at": "2030-01-01T00:00:00Z",
            "updated_at": "2030-01-01T00:00:00Z",
        }
        for skill_id, title in [
            ("skill_own", f"{str(owner.tenant_id)[:8]}-notes"),
            ("skill_theirs", "deadbeef-notes"),
        ]
    ]
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        statuses: list[int] = []
        for kind, skill_id in (
            ("custom", "skill_theirs"),
            ("anthropic", "skill_theirs"),
            ("custom", "skill_own"),
        ):
            config["skills"] = [
                {"type": kind, "skill_id": skill_id, "title": "notes", "version": "latest"}
            ]
            draft = await client.patch(
                "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
            )
            assert draft.status_code == 200, draft.text
            statuses.append(
                (await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)).status_code
            )
    assert statuses == [422, 422, 200], "only this workspace's own skills can be added"


async def test_apply_after_the_agent_moved_is_409(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        config["purpose"] = "Writes reports"
        await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        agents.agent = agents.agent.model_copy(update={"version": 5})
        stale = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"] == "Changed to v5 since your draft began", "names the version"
    assert agents.updates == [], "nothing is written"


_CHANNEL = {"id": "c1", "kind": "channel", "platform": "discord", "name": "general"}
_WEB = {"id": "web", "kind": "web", "platform": "web", "name": "Web chat"}


async def test_an_admin_applies_places_without_a_new_agent_version(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        assert [p["id"] for p in config["places"]] == ["web"], "an unruled agent answers on the web"
        config["places"] = [{**_CHANNEL, "default": True}, _WEB]
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        assert sorted(c["key"] for c in draft.json()["changes"]) == ["place:c1"], draft.text
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        assert applied.status_code == 200, applied.text
        after = (await client.get("/api/agents/ag_w")).json()
        roster = (await client.get("/api/agents")).json()
    async with db_session_factory() as db:
        policy = await load_access_policy(db, tenant_id=owner.tenant_id)
        scope = await get_scope(
            db, scope=ChannelScopeRef(tenant_id=owner.tenant_id, channel_id="c1")
        )
    assert agents.updates == [], "places are not an MA field, so the agent is not rewritten"
    assert "helper" not in policy.agent_rules, "an add leaves the agent unrestricted"
    assert scope is not None and scope.agent_name == "helper", "c1 answers with the agent"
    assert [(p["id"], p.get("default")) for p in after["places"]] == [("c1", True), ("web", None)]
    assert roster[0]["runs_in"] == ["discord", "web"], "the roster shows where it runs"


async def test_an_owner_who_is_not_an_admin_cannot_apply_places(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        config["places"] = [{**_CHANNEL, "default": True}, _WEB]
        await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        refused = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
    assert refused.status_code == 403, refused.text
    async with db_session_factory() as db:
        policy = await load_access_policy(db, tenant_id=owner.tenant_id)
    assert "helper" not in policy.agent_rules, "nothing was written"


async def test_the_catalog_offers_this_workspaces_skills_and_configured_channels(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    tenant = str(owner.tenant_id)[:8]
    agents.skills = [
        {
            "id": f"skill_{n}",
            "type": "skill",
            "display_title": title,
            "latest_version": "7",
            "source": source,
            "created_at": "2030-01-01T00:00:00Z",
            "updated_at": "2030-01-01T00:00:00Z",
        }
        for n, (title, source) in enumerate(
            [
                (f"{tenant}-channel-tidy", "custom"),
                ("deadbeef-theirs", "custom"),
                ("xlsx", "anthropic"),
            ]
        )
    ]
    async with db_session_factory.begin() as db:
        await set_fields(
            db,
            scope=ChannelScopeRef(tenant_id=owner.tenant_id, channel_id="c1"),
            tenant_id=owner.tenant_id,
            agent_name="helper",
            mode="agent",
            actor_account_id=owner.account_id,
            set_by_admin=True,
        )
        await platform_names.upsert_channel_names(
            db, tenant_id=owner.tenant_id, platform="discord", names={"c1": "general"}
        )
    token = await _token(db_session_factory, owner)
    async with _client(
        agents,
        owner.tenant_id,
        db_session_factory,
        token,
        skill_descriptions={"channel-tidy": "Keep channels clean."},
    ) as client:
        catalog = (await client.get("/api/agents/catalog")).json()
    assert [(s["type"], s["title"], s["description"], s["version"]) for s in catalog["skills"]] == [
        ("anthropic", "xlsx", "", "7"),
        ("custom", "channel-tidy", "Keep channels clean.", "7"),
    ], "another workspace's skill is left out; a shipped skill carries its description"
    assert [(c["id"], c["name"]) for c in catalog["channels"]] == [("c1", "general")]
    assert "bash" in [t["name"] for t in catalog["tools"]], "built-in tools are listed"
    models = {m["id"]: m for m in catalog["models"]}
    assert {m["backend"] for m in models.values()} == {"anthropic"}, (
        "without provider choice only Anthropic's models are offered"
    )
    assert models["claude-opus-5-5"]["fast"] is True, "a model with a fast variant says so"
    assert not any(i.endswith("-fast") for i in models), "the fast variant is not a model"


async def test_an_owner_switches_the_agent_to_another_providers_model(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The catalog offers every allowed provider, and applying one writes the provider setting."""
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        catalog = (await client.get("/api/agents/catalog")).json()
        config = (await client.get("/api/agents/ag_w")).json()
        config["model"] = {**config["model"], "id": "gpt-6-astra", "backend": "openai"}
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()
    offered = {(m["backend"], m["id"]): m for m in catalog["models"]}
    assert ("openai", "gpt-6-astra") in offered, "an allowed provider's models are offered"
    assert ("gemini", "gemini-4-argon") not in offered, "a provider not allowed here is not"
    assert offered[("openai", "gpt-6-astra")]["in_usd"] > 0, "the model carries its price"
    assert draft.status_code == 200, draft.text
    assert applied.status_code == 200, applied.text
    assert (after["model"]["backend"], after["model"]["id"]) == ("openai", "gpt-6-astra"), (
        "the agent now runs on the chosen provider and model"
    )
    assert all("model" not in update for update in agents.updates), (
        "another provider's model is never written as the Managed Agents model"
    )


class _Creatable(_Agents):
    """`_Agents` that also takes a new agent, `ag_new`, and records what is archived."""

    def __init__(self, agent: BetaManagedAgentsAgent) -> None:
        super().__init__(agent)
        self.made: BetaManagedAgentsAgent | None = None
        self.archived: list[str] = []
        self.router.add("POST", r"/v1/agents$", self._create)
        self.router.add("GET", r"/v1/agents/ag_new$", lambda _r, _m: self._made())
        self.router.add("POST", r"/v1/agents/ag_new/archive$", self._archive)

    def _list(self) -> httpx.Response:
        rows = [
            a.model_dump(mode="json")
            for a in (self.agent, self.made)
            if a is not None and a.archived_at is None
        ]
        return httpx.Response(200, json={"data": rows, "has_more": False})

    def _create(self, req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        body = json_body(req)
        self.made = ma_agent(
            id="ag_new",
            name=body["name"],
            tenant_id=self.agent.metadata["daimon_tenant"],
            metadata=body.get("metadata") or {},
            model=body["model"]["id"] if isinstance(body["model"], dict) else body["model"],
        )
        return self._made()

    def _made(self) -> httpx.Response:
        assert self.made is not None, "created first"
        return httpx.Response(200, json=self.made.model_dump(mode="json"))

    def _archive(self, _req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        self.archived.append("ag_new")
        assert self.made is not None, "created first"
        self.made = self.made.model_copy(update={"archived_at": NOW})
        return self._made()


async def test_a_new_agent_on_another_provider_is_made_or_left_unmade(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Made and switched; refused up front when the provider is off; archived when the
    switch fails after the agent was made."""
    agents, owner, _other = await _people(db_session)
    agents = _Creatable(agents.agent)
    await _admin(db_session_factory, owner)
    token = await _token(db_session_factory, owner)
    only_anthropic = await provider_choice(db_session_factory, owner, ("anthropic",))
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=only_anthropic
    ) as client:
        off = await client.post(
            "/api/agents", json={"name": "scout", "model": "gpt-6-astra"}, headers=_OWN
        )
    assert off.status_code == 403 and agents.made is None, "an off provider makes nothing"

    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        made = await client.post(
            "/api/agents", json={"name": "scout", "model": "gpt-6-astra"}, headers=_OWN
        )
    assert made.status_code == 200, made.text
    assert (made.json()["model"]["backend"], made.json()["model"]["id"]) == (
        "openai",
        "gpt-6-astra",
    ), "the new agent runs on the chosen provider"
    assert agents.archived == [], "a finished agent stays"

    async def refuse(*_a: object, **_k: object) -> None:
        raise AgentEditError("Only the agent's owner or an admin can do that.", kind="forbidden")

    agents.made = None
    monkeypatch.setattr(agent_changes, "switch_provider", refuse)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        failed = await client.post(
            "/api/agents", json={"name": "other", "model": "gpt-6-astra"}, headers=_OWN
        )
        assert failed.status_code == 403, failed.text
        assert agents.archived == ["ag_new"]
        assert agents.made is not None and agents.made.archived_at is not None
        retry = await client.post(
            "/api/agents", json={"name": "other", "model": "claude-sonnet-4-6"}, headers=_OWN
        )
    assert retry.status_code == 200, retry.text


async def test_a_failed_later_step_leaves_the_provider_unchanged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The provider setting is written last, so a refused agent write leaves it as it was."""
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    token = await _token(db_session_factory, owner)

    async def refuse(*_a: object, **_k: object) -> None:
        raise AgentEditError("This agent changed since your draft began.", kind="stale")

    monkeypatch.setattr(agent_editing, "update_agent", refuse)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        before = config["model"]
        config["system"] = "Be thorough."
        config["model"] = {**config["model"], "id": "gpt-6-astra", "backend": "openai"}
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()
    assert draft.status_code == 200, draft.text
    assert applied.status_code == 409, applied.text
    assert (after["model"]["backend"], after["model"]["id"]) == (
        before["backend"],
        before["id"],
    ), "no half-switched agent: the provider is untouched"


async def test_a_failed_provider_write_keeps_the_saved_change_and_says_so(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The switch is written last: when it fails the rest stays saved, the draft is
    gone, and the editor is told the model did not change."""
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    token = await _token(db_session_factory, owner)

    async def refuse(*_a: object, **_k: object) -> None:
        raise AgentEditError("The model changed since your draft began", kind="stale")

    monkeypatch.setattr(agent_changes, "write_provider_switch", refuse)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        before = config["model"]
        config["system"] = "Be thorough."
        config["model"] = {**config["model"], "id": "gpt-6-astra", "backend": "openai"}
        await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()
        draft = await client.get("/api/agents/ag_w/draft")
    from daimon.core.agent_guidance import without_credential_guidance

    assert applied.status_code == 409, applied.text
    assert applied.json()["detail"] == "Saved, but the model didn't change. Try again."
    assert without_credential_guidance(agents.agent.system or "") == "Be thorough.", (
        "the rest is saved"
    )
    assert after["model"]["backend"] == before["backend"], "the provider did not move"
    assert draft.json() is None, "the saved draft is gone"


async def test_a_draft_is_stale_once_the_provider_moved(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A draft that changes only the Anthropic model does not land while the agent runs
    on the provider an admin picked after the draft began."""
    agents, owner, admin = await _people(db_session)
    await _admin(db_session_factory, owner)
    await _admin(db_session_factory, admin)
    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    owner_token = await _token(db_session_factory, owner)
    admin_token = await _token(db_session_factory, admin)
    async with _client(
        agents, owner.tenant_id, db_session_factory, owner_token, settings=settings, with_turns=True
    ) as client:
        catalog = (await client.get("/api/agents/catalog")).json()
        config = (await client.get("/api/agents/ag_w")).json()
        other_claude = next(
            m["id"]
            for m in catalog["models"]
            if m["backend"] == "anthropic" and m["id"] != config["model"]["id"]
        )
        config["model"] = {**config["model"], "id": other_claude}
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
    async with _client(
        agents, owner.tenant_id, db_session_factory, admin_token, settings=settings, with_turns=True
    ) as client:
        moved = (await client.get("/api/agents/ag_w")).json()
        moved["model"] = {**moved["model"], "id": "gpt-6-astra", "backend": "openai"}
        await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": moved}, headers=_OWN
        )
        switched = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
    async with _client(
        agents, owner.tenant_id, db_session_factory, owner_token, settings=settings, with_turns=True
    ) as client:
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()
    assert draft.status_code == 200, draft.text
    assert switched.status_code == 200, switched.text
    assert agents.agent.version == 3, "the switch left the agent's version alone"
    assert applied.status_code == 409, applied.text
    assert (after["model"]["backend"], after["model"]["id"]) == ("openai", "gpt-6-astra"), (
        "the stale draft changed nothing"
    )


async def test_a_member_who_is_not_owner_or_admin_cannot_switch_the_provider(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, member = await _people(db_session)
    settings = await provider_choice(db_session_factory, owner, ("anthropic", "openai"))
    token = await _token(db_session_factory, member)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        config = (await client.get("/api/agents/ag_w")).json()
        before = config["model"]
        config["model"] = {**config["model"], "id": "gpt-6-astra", "backend": "openai"}
        draft = await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
        )
        applied = await client.post("/api/agents/ag_w/apply", json={}, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()
    assert (draft.status_code, applied.status_code) == (403, 403), (draft.text, applied.text)
    assert after["model"]["backend"] == before["backend"], "the provider stays"


async def test_templates_are_blank_plus_the_marked_default_agents(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    writer = AgentSpec(
        name="writer",
        model="claude-sonnet-4-6",
        description="Drafts posts",
        system="Write.",
        template=True,
    )
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, agent_templates=(writer,)
    ) as client:
        listed = (await client.get("/api/agents/templates")).json()
        missing = await client.post(
            "/api/agents", json={"name": "x", "template": "nope"}, headers=_OWN
        )
    assert [(t["id"], t["purpose"]) for t in listed] == [("blank", ""), ("writer", "Drafts posts")]
    assert missing.status_code == 404, "an unknown template is refused"


async def test_the_owner_stores_and_removes_a_servers_token(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = {"type": "url", "name": "notes", "url": "https://notes.example.com/mcp"}
    agents, owner, _other = await _people(db_session, mcp_servers=[server])
    SignInVaults(agents.router)
    token = await _token(db_session_factory, owner)
    owner_id = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w")

    async def stored() -> list[str]:
        async with db_session_factory() as db:
            rows = await credentials_store.list_credentials(
                db, tenant_id=owner.tenant_id, agent_id=owner_id
            )
        return [row.mcp_server_url for row in rows]

    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        saved = await client.put(
            "/api/agents/ag_w/mcp/notes/token", json={"token": " secret "}, headers=_OWN
        )
        after_save = await stored()
        unknown = await client.put(
            "/api/agents/ag_w/mcp/nope/token", json={"token": "x"}, headers=_OWN
        )
        removed = await client.delete("/api/agents/ag_w/mcp/notes/token", headers=_OWN)
        after_remove = await stored()

    assert saved.json() == {"ok": True} and after_save == ["https://notes.example.com/mcp"]
    assert unknown.status_code == 404, "only a server the agent has can take a token"
    assert removed.json()["ok"] is True and after_remove == [], "removing it signs the agent out"


async def test_removing_a_servers_token_clears_every_vault_copy_or_says_which_wait(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    url = "https://notes.example.com/mcp"
    server = {"type": "url", "name": "notes", "url": url}
    agents, owner, other = await _people(db_session, mcp_servers=[server])
    vaults = SignInVaults(agents.router)
    agent_id = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w")
    vaults.hold(owner.account_id, agent_id, url, kind="static_bearer")
    vaults.hold(other.account_id, agent_id, url + "/", kind="static_bearer")
    kept = {
        vaults.hold(owner.account_id, uuid.uuid4(), url, kind="static_bearer"),
        vaults.hold(owner.account_id, agent_id, "https://b.example/mcp", kind="static_bearer"),
        vaults.hold(other.account_id, agent_id, url),
    }
    stuck = next(
        v for v, held in vaults.vaults.items() if str(owner.account_id) in held["display_name"]
    )
    token = await _token(db_session_factory, owner)
    path = "/api/agents/ag_w/mcp/notes/token"
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        assert (await client.put(path, json={"token": "secret"}, headers=_OWN)).status_code == 200
        vaults.refused = {stuck}
        partly = await client.delete(path, headers=_OWN)
        assert len(vaults.credentials) == len(kept) + 1, "the other vault is cleared meanwhile"
        vaults.refused, vaults.refusing = set(), True
        unread = await client.delete(path, headers=_OWN)
        vaults.refusing = False
        done = await client.delete(path, headers=_OWN)
    for answer in (partly, unread):
        assert answer.status_code == 200, f"the token is removed: {answer.text}"
        assert answer.json()["notice"].startswith("Daimon stopped using this token. Some copies")
    assert done.json() == {"ok": True, "notice": None}, "nothing is left"
    assert set(vaults.credentials) == kept, "sign-ins, other servers and other agents stay"


async def test_reserved_server_token_put_refuses_after_resolution_but_delete_works(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A removal goes by the credential: a real copy goes whatever the server is called, and
    what Daimon signs for people stays. The page is told which servers take no token."""
    elsewhere = "https://elsewhere.example/mcp"
    own_url = "https://daimon.example/mcp"
    urls = {
        "orchard-ledger": elsewhere,
        "daimon-mcp": own_url,
        "plain-ledger": signed_server_url(own_url, "plain-ledger"),
        "github": GITHUB_COPILOT_MCP_URL,
    }
    refusing = ["orchard-ledger", "daimon-mcp", "plain-ledger"]
    servers = [{"type": "url", "name": name, "url": url} for name, url in urls.items()]
    agents, owner, other = await _people(db_session, mcp_servers=servers)
    agent_id = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w")
    vaults = SignInVaults(agents.router)
    stamp, signed = {METADATA_VERSION_KEY: "v1"}, {"daimon_chat_identity": "v3"}
    vaults.hold(owner.account_id, agent_id, elsewhere, kind="static_bearer", metadata=stamp)
    kept = {
        vaults.hold(other.account_id, agent_id, elsewhere, kind="static_bearer", metadata=signed)
    } | {
        vaults.hold(person.account_id, agent_id, url, kind="static_bearer")
        for person in (owner, other)
        for name, url in urls.items()
        if name != "orchard-ledger"
    }
    async with db_session_factory.begin() as db:
        for server in servers:  # stored before the server's name was reserved
            await credentials_store.upsert_credential(
                db,
                tenant_id=owner.tenant_id,
                agent_id=agent_id,
                mcp_server_url=server["url"],
                encrypted_token=b"old",
            )
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example:example@localhost/example"},
            "mcp": {"public_url": own_url},
            "mcp_identity": McpIdentitySettings(
                servers=[
                    DoorServer(
                        name="orchard-ledger",
                        url="https://orchard.example/mcp",
                        issuer="daimon",
                        audience="orchard-ledger",
                        workspaces=["discord:1"],
                        door={"tools": []},
                    )
                ]
            ),
        }
    )
    owner_token = await _token(db_session_factory, owner)
    other_token = await _token(db_session_factory, other)
    async with _client(
        agents, owner.tenant_id, db_session_factory, owner_token, settings=settings
    ) as client:
        refused = await client.put(
            "/api/agents/ag_w/mcp/orchard-ledger/token", json={"token": "synthetic"}, headers=_OWN
        )
        unknown = await client.put(
            "/api/agents/ag_w/mcp/nope/token", json={"token": "synthetic"}, headers=_OWN
        )
        own = [
            await client.put(
                f"/api/agents/ag_w/mcp/{name}/token", json={"token": "synthetic"}, headers=_OWN
            )
            for name in ("daimon-mcp", "plain-ledger")
        ]
        shown = (await client.get("/api/agents/ag_w")).json()
        removed = [
            await client.delete(f"/api/agents/ag_w/mcp/{server['name']}/token", headers=_OWN)
            for server in servers
        ]
    async with _client(
        agents, owner.tenant_id, db_session_factory, other_token, settings=settings
    ) as client:
        no_access = await client.put(
            "/api/agents/ag_w/mcp/orchard-ledger/token", json={"token": "synthetic"}, headers=_OWN
        )
    async with db_session_factory() as db:
        stored = await credentials_store.list_credentials(
            db,
            tenant_id=owner.tenant_id,
            agent_id=agent_id,
        )
    assert refused.status_code == 422 and refused.json()["detail"] == (
        "This connection isn’t ready yet. Nothing was changed."
    )
    assert unknown.status_code == 404
    assert set(vaults.credentials) == kept, "the copy goes, Daimon's own credentials stay"
    assert [answer.json() for answer in removed] == [{"ok": True, "notice": None}] * len(servers)
    assert [(answer.status_code, answer.json()["detail"]) for answer in own] == [
        (422, "Daimon signs in to this server itself, so it takes no shared token.")
    ] * 2
    assert shown["no_shared_token"] == refusing, "the page offers no token field on these"
    assert no_access.status_code in (403, 404)
    assert stored == ()


async def test_a_member_who_cannot_edit_cannot_store_a_token(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = {"type": "url", "name": "notes", "url": "https://notes.example.com/mcp"}
    agents, owner, other = await _people(db_session, mcp_servers=[server])
    token = await _token(db_session_factory, other)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        refused = await client.put(
            "/api/agents/ag_w/mcp/notes/token", json={"token": "x"}, headers=_OWN
        )
    assert refused.status_code in (403, 404), refused.text


_SKILL_MD = "---\nname: notes\ndescription: Take notes.\n---\nWrite them down.\n"


async def test_a_member_who_cannot_edit_the_agent_cannot_read_or_save_its_skill_files(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await _people(db_session)
    token = await _token(db_session_factory, other)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        read = await client.get("/api/agents/ag_w/skills/sk_1/files?version=1")
        save = await client.post(
            "/api/agents/ag_w/skills",
            json={"skill_id": None, "files": {"SKILL.md": _SKILL_MD}},
            headers=_OWN,
        )
    assert (read.status_code, save.status_code) == (403, 403), "skill files follow edit rights"


async def test_saving_a_skill_with_a_path_outside_the_skill_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        refused = [
            await client.post(
                "/api/agents/ag_w/skills",
                json={"skill_id": None, "files": {"SKILL.md": _SKILL_MD, path: "x"}},
                headers=_OWN,
            )
            for path in ("../evil.md", "/etc/passwd", "refs/../../evil.md")
        ]
    assert [r.status_code for r in refused] == [422, 422, 422], "a path that escapes is refused"
    assert agents.updates == [], "nothing is written to the agent"


async def test_saving_a_skill_file_over_the_size_limit_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await _people(db_session)
    token = await _token(db_session_factory, owner)
    big = "x" * (agent_skill_files.MAX_EDIT_BYTES + 1)
    async with _client(agents, owner.tenant_id, db_session_factory, token) as client:
        refused = await client.post(
            "/api/agents/ag_w/skills",
            json={"skill_id": None, "files": {"SKILL.md": _SKILL_MD, "big.md": big}},
            headers=_OWN,
        )
    assert refused.status_code == 422, "an oversize body is refused"
    assert agents.updates == [], "nothing is written to the agent"
