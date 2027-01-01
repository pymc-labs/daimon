"""The model preview and the consent an apply carries, over the web routes."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgentReference, BetaManagedAgentsMultiagent
from daimon.core.channel_backend import NO_CAPTURE, make_backend_service
from daimon.core.models_catalog import list_model_choices
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN as _OWN
from .agent_support import Agents, provider_choice
from .agent_support import agent_client as _client
from .agent_support import agent_people as _people
from .agent_support import make_admin as _admin
from .agent_support import sign_in_token as _token

pytestmark = pytest.mark.usefixtures("provider_keys")

_OPENAI = "openai:gpt-6-astra"


async def _moved_draft(client: httpx.AsyncClient, agents: Agents) -> None:
    """Draft the agent onto the OpenAI model."""
    config = (await client.get("/api/agents/ag_w")).json()
    config["model"] = {**config["model"], "id": "gpt-6-astra", "backend": "openai"}
    draft = await client.patch(
        "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=_OWN
    )
    assert draft.status_code == 200, draft.text
    assert agents.agent.version == 3, "a draft changes nothing yet"


async def test_the_web_catalog_is_the_core_catalog(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every model the editor lists is one core offers this workspace, and no other,
    self-hosted ones included."""
    from . import test_admin_routes

    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    await test_admin_routes._seed_selfhosted(db_session_factory, owner.tenant_id, "gw/a")  # pyright: ignore[reportPrivateUsage]
    settings = provider_choice(monkeypatch, "openai")
    offer = await make_backend_service(
        db_session_factory, settings.turn, capture_source=NO_CAPTURE
    ).model_offer(owner.tenant_id)
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings
    ) as client:
        web = (await client.get("/api/agents/catalog")).json()["models"]
    core = list_model_choices(offer=offer, default=None)
    assert {(m["backend"], m["id"]) for m in web} == {(c.provider, c.id) for c in core}, (
        "the web catalog is core's catalog"
    )
    assert ("selfhosted", "gw/a") in {(m["backend"], m["id"]) for m in web}


async def test_a_provider_apply_lands_with_no_consent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The apply switches with nothing accepted; an older client's consent fields are ignored."""
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        preview = (await client.get(f"/api/agents/ag_w/model-preview?value={_OPENAI}")).json()
        await _moved_draft(client, agents)
        old: dict[str, object] = {
            "accepted_drops": [],
            "preview_digest": "0" * 64,
            "preview_revision": 9,
        }
        applied = await client.post("/api/agents/ag_w/apply", json=old, headers=_OWN)
        after = (await client.get("/api/agents/ag_w")).json()["model"]
    assert preview["moves"] and preview["allowed"], "the preview says the move is allowed"
    assert preview["drops"], "the preview lists what the other provider drops"
    assert "card" not in preview and "digest" not in preview, f"nothing to confirm: {preview}"
    assert preview["lines"][0].startswith("Off on OpenAI: "), preview["lines"]
    assert applied.status_code == 200, applied.text
    assert (after["backend"], after["id"]) == ("openai", "gpt-6-astra"), "the pick landed"


async def test_a_preview_is_of_the_agent_that_is_open_not_of_its_namesake(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A name finds the newer of two; only that one works with other agents."""
    agents, owner, _other = await _people(db_session, created_at=datetime(2029, 1, 1, tzinfo=UTC))
    agents.others = [
        agents.agent.model_copy(
            update={
                "id": "ag_namesake",
                "created_at": datetime(2030, 1, 1, tzinfo=UTC),
                "multiagent": BetaManagedAgentsMultiagent(
                    type="coordinator",
                    agents=[BetaManagedAgentsAgentReference(id="ag_w", type="agent", version=3)],
                ),
            }
        )
    ]
    agents.router.add_agent(agents.others[0])
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        shown = (await client.get(f"/api/agents/ag_w/model-preview?value={_OPENAI}")).json()
    assert shown["refusal"] is None and shown["moves"] is True, shown
    assert shown["capabilities"] == ["memory", "sandbox"], "its own, and nothing of the other's"


async def test_a_preview_of_a_model_not_offered_is_refused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A provider the deployment has no key for has no preview, and says who can help."""
    agents, owner, _other = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch)
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        shown = await client.get(f"/api/agents/ag_w/model-preview?value={_OPENAI}")
    body = shown.json()
    assert shown.status_code == 200, shown.text
    assert body["refusal"] is not None and body["allowed"] is False, "the preview is a refusal"
