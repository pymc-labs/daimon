"""The model a chat header shows, and the refusal card's way back to Claude."""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsModelConfig
from daimon.adapters.web.chat_model import model_on, thread_model
from daimon.adapters.web.refusals import backend_refusal
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends, tenants
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import (
    AgentBackendRevision,
    FeatureTarget,
    WebPersonRow,
    WebThreadRow,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.web_identity import place_of, thread_key
from daimon.testing.factories import make_tenant_config
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN as _OWN
from .agent_support import agent_client as _client
from .agent_support import agent_people as _people
from .agent_support import make_admin as _admin
from .agent_support import provider_choice
from .agent_support import sign_in_token as _token

pytestmark = pytest.mark.usefixtures("provider_keys")


def _denied(cause: str | None) -> AdmissionDenied:
    return AdmissionDenied(
        reason="backend_unsupported",
        cause=cause,  # pyright: ignore[reportArgumentType]
        provider="openai",
    )


async def _bound_chat(db: AsyncSession, person: WebPersonRow) -> WebThreadRow:
    """A chat with `helper` as the web opens one: bound to it."""
    thread = await chat_store.create_thread(
        db,
        tenant_id=person.tenant_id,
        person_id=person.id,
        agent_id="ag_w",
        agent_name="helper",
        title="New chat",
    )
    await create_binding(
        db,
        tenant_id=person.tenant_id,
        platform="web",
        parent_channel_id=place_of(person.id),
        thread_id=thread_key(thread.id),
        responder_ma_agent_id="ag_w",
        responder_name="helper",
        creator_account_id=person.account_id,
        kind="web",
    )
    return thread


def test_the_header_model_follows_the_provider_the_chat_is_on() -> None:
    """Claude shows the agent's own model; another provider shows what the agent last
    picked there, else that provider's default."""
    agent = ma_agent(model="claude-sonnet-4-6")
    picked = AgentBackendRevision(
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        local=1,
        backend="openai",
        model="gpt-6-astra",
        agent_name=agent.name,
        preview_digest="p",
        digest="d",
        previous_local=None,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    assert model_on(agent, "anthropic", picked) == "claude-sonnet-4-6", "Claude is the record"
    assert model_on(agent, "openai", picked) == "gpt-6-astra", "the model picked on that provider"
    assert model_on(agent, "openai", None) != "claude-sonnet-4-6", "never a Claude id elsewhere"
    fast = ma_agent(model=BetaManagedAgentsModelConfig(id="claude-opus-5-5", speed="fast"))
    assert model_on(fast, "anthropic", None) == "claude-opus-5-5-fast", "fast has its own name"


def test_a_refusal_card_offers_the_way_back_only_to_an_admin() -> None:
    """An admin gets the Switch back action; anyone else is told who can help."""
    causes = ("channel_pin", "provider_not_configured", "network_limits")
    for cause in (*causes, None):
        admin = backend_refusal(_denied(cause), agent="Scout", admin=True)
        member = backend_refusal(_denied(cause), agent="Scout", admin=False)
        assert admin.action == "switch_back_to_claude", f"{cause}: an admin can switch back"
        assert member.action is None, f"{cause}: a member has no button"
        assert member.help == "Ask an admin.", f"{cause}: a member is sent to an admin"


def test_a_record_on_claude_card_offers_no_way_back_to_claude() -> None:
    """Claude is what can't run it, so the admin is told to move the agent instead."""
    admin = backend_refusal(_denied("record_on_claude"), agent="Scout", admin=True)
    assert admin.title == "Scout is one of Daimon's own agents, which Claude can't run."
    assert (admin.help, admin.action) == ("Switch it to another provider.", None)


async def test_the_way_back_answers_with_a_line_or_the_words_that_refuse(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An admin's button on a chat answers with a line; a member's is refused in words."""
    agents, owner, member = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    async with db_session_factory.begin() as db:
        threads = [await _bound_chat(db, person) for person in (owner, member)]
    answers: list[httpx.Response] = []
    for person, thread in zip((owner, member), threads, strict=True):
        token = await _token(db_session_factory, person)
        async with _client(
            agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
        ) as client:
            answers.append(
                await client.post(f"/api/chat/sessions/{thread.id}/switch-back", headers=_OWN)
            )
    admin_answer, member_answer = answers
    assert admin_answer.status_code == 200 and admin_answer.json()["line"], admin_answer.text
    assert member_answer.status_code == 403, member_answer.text
    assert "admin" in member_answer.json()["detail"].lower(), "the refusal names who can help"


async def test_a_chat_keeps_its_own_model_and_a_member_cannot_move_it_off_the_provider(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Claude pick on a Claude agent is kept at once and shows in the header; a pick on
    another provider is refused in words to someone who neither owns the agent nor is an admin."""
    agents, owner, member = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    async with db_session_factory.begin() as db:
        threads = [await _bound_chat(db, person) for person in (owner, member)]
    haiku, luna = "anthropic:claude-haiku-5-5", "openai:gpt-6-luna"
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        base = f"/api/chat/sessions/{threads[0].id}"
        offered = (await client.get(f"{base}/models", headers=_OWN)).json()
        assert haiku in {c["value"] for c in offered["choices"]}, offered
        assert offered["current"] is None
        kept = await client.put(base + "/model", json={"value": haiku}, headers=_OWN)
        assert kept.status_code == 200, kept.text
        assert (await client.get(f"{base}/models", headers=_OWN)).json()["current"] == haiku
        await client.get("/api/chat/agents", headers=_OWN)  # the roster the header reads
        header = (await client.get(base, headers=_OWN)).json()["session"]
        assert header["agent"]["model"] == "claude-haiku-5-5", header
        listed = (await client.get("/api/chat/sessions", headers=_OWN)).json()
        assert [row["agent"]["model"] for row in listed] == ["claude-haiku-5-5"], listed

    async with db_session_factory.begin() as db:  # on by default; this agent turns it off
        await set_feature_value(
            db,
            tenant_id=owner.tenant_id,
            target=FeatureTarget("agent", agent_id="ag_w"),
            key="thread_providers",
            value="off",
            set_by=None,
            surface="chat",
        )
    token = await _token(db_session_factory, member)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        base = f"/api/chat/sessions/{threads[1].id}"
        put = await client.put(base + "/model", json={"value": luna}, headers=_OWN)
        assert put.status_code == 403, put.text


async def test_the_header_shows_the_model_of_the_provider_the_agent_runs_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A chat nobody pinned runs the agent's own backend, so the header shows its model."""
    _, owner, _ = await _people(db_session)
    async with db_session_factory.begin() as db:
        await agent_backends.put_revision(
            db,
            tenant_id=owner.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w"),
            local=1,
            backend="openai",
            model="gpt-6-astra",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="p",
        )
        thread = await chat_store.create_thread(
            db,
            tenant_id=owner.tenant_id,
            person_id=owner.id,
            agent_id="ag_w",
            agent_name="helper",
            title="New chat",
        )
    runtime = cast(Any, SimpleNamespace(sessionmaker=db_session_factory))
    shown = await thread_model(
        runtime, cast(Any, SimpleNamespace(person=owner)), thread, ma_agent(id="ag_w")
    )
    assert shown == "gpt-6-astra"


async def test_a_bound_chats_controls_act_on_its_own_agent_and_not_on_a_namesake(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents, owner, _ = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    newer = ma_agent(
        id="ag_namesake",
        name="helper",
        tenant_id=owner.tenant_id,
        created_at=datetime(2031, 1, 1, tzinfo=UTC),
    )
    both = [agents.agent.model_dump(mode="json"), newer.model_dump(mode="json")]
    agents.router.routes.insert(
        0, ("GET", re.compile(r"/v1/agents"), lambda _r, _m: list_response(both))
    )
    ids = {
        key: derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id=key)
        for key in ("ag_w", "ag_namesake")
    }
    async with db_session_factory.begin() as db:
        for agent_id in ids.values():
            await agent_backends.put_revision(
                db,
                tenant_id=owner.tenant_id,
                agent_id=agent_id,
                local=1,
                backend="openai",
                model="gpt-6-astra",
                digest="d",
                previous_local=None,
                agent_name="helper",
                preview_digest="p",
            )
        thread = await _bound_chat(db, owner)
    token = await _token(db_session_factory, owner)
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:
        back = await client.post(f"/api/chat/sessions/{thread.id}/switch-back", headers=_OWN)
    assert back.status_code == 200, back.text
    async with db_session_factory() as db:
        on = {
            key: await agent_backends.current(db, owner.tenant_id, agent_id)
            for key, agent_id in ids.items()
        }
    assert {key: row.backend if row else "none" for key, row in on.items()} == {
        "ag_w": None,
        "ag_namesake": "openai",
    }


async def test_a_chats_model_controls_act_on_the_agent_that_answers_now(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """This chat is bound to no agent. `gone` answered it last; `helper` answers it now."""
    agents, owner, _ = await _people(db_session)
    await _admin(db_session_factory, owner)
    settings = provider_choice(monkeypatch, "openai")
    helper = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w")
    async with db_session_factory.begin() as db:
        tenant = await tenants.get_tenant(db, owner.tenant_id)
        await make_tenant_config(db, tenant=tenant, agent_name="helper")
        await agent_backends.put_revision(
            db,
            tenant_id=owner.tenant_id,
            agent_id=helper,
            local=1,
            backend="openai",
            model="gpt-6-astra",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="p",
        )
        thread = await chat_store.create_thread(
            db,
            tenant_id=owner.tenant_id,
            person_id=owner.id,
            agent_id="ag_gone",
            agent_name="gone",
            title="New chat",
        )
    token = await _token(db_session_factory, owner)
    base = f"/api/chat/sessions/{thread.id}"
    async with _client(
        agents, owner.tenant_id, db_session_factory, token, settings=settings, with_turns=True
    ) as client:

        async def shown() -> tuple[str, str]:
            agent = (await client.get(base, headers=_OWN)).json()["session"]["agent"]
            return agent["name"], agent["model"]

        assert await shown() == ("helper", "gpt-6-astra")
        back = await client.post(f"{base}/switch-back", json={"agent_id": "ag_w"}, headers=_OWN)
        assert back.status_code == 200, back.text
        async with db_session_factory() as db:
            now = await agent_backends.current(db, owner.tenant_id, helper)
        assert now is not None and now.backend is None, "the agent that answers left OpenAI"
        offered = await client.get(f"{base}/models?agent_id=ag_w", headers=_OWN)
        assert offered.status_code == 200, offered.text
        haiku = "anthropic:claude-haiku-5-5"
        assert haiku in {choice["value"] for choice in offered.json()["choices"]}
        picked = await client.put(
            f"{base}/model", json={"value": haiku, "agent_id": "ag_w"}, headers=_OWN
        )
        assert picked.status_code == 200, picked.text
        assert await shown() == ("helper", "claude-haiku-5-5")
