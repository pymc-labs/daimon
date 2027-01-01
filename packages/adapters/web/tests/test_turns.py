"""Real web turns over a scripted Managed Agents stream, down to the saved reply."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMessageEvent,
    BetaManagedAgentsAgentToolResultEvent,
    BetaManagedAgentsAgentToolUseEvent,
    BetaManagedAgentsSessionEndTurn,
    BetaManagedAgentsSessionStatusIdleEvent,
    BetaManagedAgentsTextBlock,
)
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools.channel_budgets import OriginSpend, origin_spend
from daimon.adapters.web import turns as turns_module
from daimon.adapters.web.stream import Event
from daimon.adapters.web.turns import WebTurns
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.artifact_pages.access import PageChange
from daimon.core.authz import Surface
from daimon.core.config import ArtifactPagesSettings
from daimon.core.errors import TurnError
from daimon.core.handoff_context import TranscriptTurn, render_previous_session
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import (
    accounts,
    agent_backends,
    mux_state,
    spend_allowances,
    tenants,
    turn_outcomes,
    usage_events,
    workflows,
)
from daimon.core.stores import artifact_pages as artifact_store
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_memory_stores import insert_memory_store, insert_personal_memory_store
from daimon.core.stores.domain import (
    FeatureTarget,
    Role,
    WebMessageBlocks,
    WebMessageRow,
    WebThreadRow,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.shared_channels import is_channel_shared
from daimon.core.stores.thread_models import set_thread_model
from daimon.core.stores.thread_sessions import get_live_thread_session, list_orphaned_turns
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.admission import admit
from daimon.core.turn.approvals import admitted_page_publish
from daimon.core.turn.invocation import human_invocation
from daimon.core.turn.notices import PUBLISHING_HOLD_LINES
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.core.web_identity import WebRoleName, place_of, principal_of, thread_key
from daimon.core.workspace_transfer import TranscriptOnly
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.turn_fakes import holds_an_admins_turn
from daimon.testing.turn_router import AGENT_ID, AGENT_TEXT, ENV_ID, build_turn_router
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ProviderError
from mux.profiles import backend_selection
from mux.testing.drivers.anthropic.ma import MARouter, json_body, not_found_response, sse_response
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME, ma_model_usage, ma_session
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import (
    SESSION_ID,
    STREAM,
    Workspace,
    build_turns,
    funded_workspace,
    new_thread,
    one_session,
    own_transactions,  # noqa: F401
    person_becomes,
    visitor_of,
)

pytestmark = pytest.mark.usefixtures("provider_keys")

NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def _run(
    turns: WebTurns, factory: async_sessionmaker[AsyncSession], ws: Workspace, text: str = "hi"
) -> tuple[WebThreadRow, list[Event]]:
    thread, message = await new_thread(factory, ws, text)
    return thread, await _answer(turns, factory, ws, thread, message)


async def _answer(
    turns: WebTurns,
    factory: async_sessionmaker[AsyncSession],
    ws: Workspace,
    thread: WebThreadRow,
    message: WebMessageRow,
    *,
    role: WebRoleName = "member",
) -> list[Event]:
    async with factory() as session:
        principal = await principal_of(
            session, ws.person, "visitor" if ws.person.kind == "visitor" else role
        )
    stream = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
    events = [event async for _, event in stream.segment(0)]
    await turns.drain(10)
    return events


def _tool_script() -> list[dict[str, Any]]:
    def model(cls: Any, **fields: Any) -> dict[str, Any]:
        return cls(processed_at=NOW, **fields).model_dump(mode="json")

    return [
        model(
            BetaManagedAgentsAgentToolUseEvent,
            id="evt_tool",
            type="agent.tool_use",
            name="web_search",
            input={"query": "q3 spend"},
        ),
        model(
            BetaManagedAgentsAgentToolResultEvent,
            id="evt_result",
            type="agent.tool_result",
            tool_use_id="evt_tool",
            content=[BetaManagedAgentsTextBlock(type="text", text="found")],
        ),
        model(
            BetaManagedAgentsAgentMessageEvent,
            id="evt_msg",
            type="agent.message",
            content=[BetaManagedAgentsTextBlock(type="text", text="Spend rose.")],
        ),
        model(
            BetaManagedAgentsSessionStatusIdleEvent,
            id="evt_idle",
            type="session.status_idle",
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]


async def test_a_turn_streams_its_answer_and_saves_it(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        thread, events = await _run(turns, db_session_factory, ws)

    done = events[-1]
    assert done["type"] == "done" and done["message"]["content"] == AGENT_TEXT, events
    assert "".join(e["text"] for e in events if e["type"] == "delta") == AGENT_TEXT
    async with db_session_factory() as session:
        [_, reply] = await chat_store.list_messages(session, thread_id=thread.id)
    assert (reply.role, reply.status, reply.content) == ("assistant", "done", AGENT_TEXT)
    assert str(reply.id) == done["message"]["id"], "the saved reply is the one streamed"
    assert turns.streams.running(thread.id) is None, "the stream closes with the turn"


@pytest.mark.parametrize("held", [False, True])
async def test_an_admins_turn_found_held_after_admission_says_so(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    held: bool,
) -> None:
    """The chat is about another member's private workflow, which only an admin may see."""
    ws = await funded_workspace(db_session_factory, platform="web")
    async with db_session_factory.begin() as session:
        tenant = await tenants.get_tenant(session, ws.tenant_id)
        workflow = await workflows.create_workflow(
            session,
            tenant_id=tenant.id,
            owner_account_id=(await make_account(session, tenant=tenant)).id,
            name="Month end",
            spec={},
        )
        thread = await chat_store.create_thread(
            session,
            tenant_id=ws.tenant_id,
            person_id=ws.person.id,
            agent_id=AGENT_ID,
            agent_name=DEFAULT_AGENT_NAME,
            title="New chat",
            subject={"kind": "workflow", "id": str(workflow.id)},
        )
        message, _ = await chat_store.insert_user_message(
            session,
            tenant_id=ws.tenant_id,
            thread_id=thread.id,
            message_id=uuid.uuid4(),
            content="hi",
            blocks=WebMessageBlocks(),
        )
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    sent: list[str] = []
    run = turns_module.run_prepared_turn

    async def reads(*args: Any, **kwargs: Any) -> Any:
        sent.append(kwargs["user_message"])
        return await run(*args, **kwargs)

    if held:
        bind = turns_module.bind_session
        monkeypatch.setattr(turns_module, "bind_session", holds_an_admins_turn(bind))
    monkeypatch.setattr(turns_module, "run_prepared_turn", reads)
    with one_session():
        await _answer(turns, db_session_factory, ws, thread, message, role="admin")
    (words,) = sent
    told = '"effective_role":"user"' in words.replace(" ", ""), "Month end" in words
    assert told == ((True, False) if held else (False, True))


@pytest.mark.parametrize(
    ("replacement", "personal_enabled"),
    [
        ("memory", True),
        ("memory", False),
        ("model-with-transcript", True),
        ("model-without-transcript", True),
    ],
    ids=["private-memory", "shared-only", "model-with-transcript", "model-without-transcript"],
)
async def test_a_replaced_web_session_receives_its_history_once(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    personal_enabled: bool,
    replacement: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_question = "remember the first question"
    next_model = "claude-opus-5-5"
    change_model = replacement.startswith("model")
    transferred = []

    async def transfer(*args: Any, **kwargs: Any) -> TranscriptOnly:
        transferred.append(kwargs["old_session_id"])
        transcript = (
            render_previous_session(
                [
                    TranscriptTurn(role="user", text=first_question),
                    TranscriptTurn(role="agent", text=AGENT_TEXT),
                ],
                from_agent_name=DEFAULT_AGENT_NAME,
            )
            if replacement == "model-with-transcript"
            else ""
        )
        return TranscriptOnly(transcript=transcript, gap_reason="checkpoint_timeout")

    monkeypatch.setattr("daimon.core.workspace_transfer.transfer_workspace", transfer)
    ws = await funded_workspace(db_session_factory)
    agent_uuid = derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT_ID)
    async with db_session_factory.begin() as session:
        await insert_memory_store(
            session, tenant_id=ws.tenant_id, agent_id=agent_uuid, memory_store_id="mem_shared"
        )
        await insert_personal_memory_store(
            session,
            tenant_id=ws.tenant_id,
            agent_id=agent_uuid,
            account_id=ws.person.account_id,
            memory_store_id="mem_personal",
        )
        await set_feature_value(
            session,
            tenant_id=ws.tenant_id,
            target=FeatureTarget("workspace"),
            key="dm_memory_read_only",
            value="on",
            set_by=None,
            surface="chat",
        )
        if not personal_enabled:
            await set_feature_value(
                session,
                tenant_id=ws.tenant_id,
                target=FeatureTarget("workspace"),
                key="memory_personal",
                value="off",
                set_by=None,
                surface="chat",
            )
        principal = await principal_of(session, ws.person, "member")

    sent: list[dict[str, Any]] = []
    hits: list[str] = []
    mounts: list[list[Any]] = []
    router = build_turn_router(
        str(ws.tenant_id), sent_event_bodies=sent, stream_hits=hits, fresh_event_ids=True
    )

    def create(request: httpx.Request, _: Any) -> httpx.Response:
        body = json_body(request)
        resources = body.get("resources", [])
        mounts.append([r for r in resources if r["type"] == "memory_store"])
        if len(mounts) == 1 and not change_model:
            # The first response represents a conversation an earlier release gave a
            # writable store.
            resources = [
                *resources,
                {"type": "memory_store", "memory_store_id": "mem_shared", "access": "read_write"},
            ]
        created = ma_session(
            id=f"sess_web_{len(mounts)}",
            agent_id=AGENT_ID,
            environment_id=ENV_ID,
            model=next_model if change_model and len(mounts) > 1 else None,
            metadata=body["metadata"],
            resources=resources,
        )
        router.add_session(created, with_archive=True)
        return httpx.Response(200, json=created.model_dump(mode="json"))

    router.add("POST", "/v1/sessions", create)
    turns = build_turns(db_session_factory, router, tmp_path)
    assert turns.deps.settings is not None
    turns.deps.settings.anthropic.api_key = SecretStr("test")
    thread, message = await new_thread(db_session_factory, ws, first_question)

    async def send() -> None:
        stream = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
        events = [event async for _, event in stream.segment(0)]
        await turns.drain(10)
        assert events[-1]["message"]["content"] == AGENT_TEXT, events

    await send()
    if change_model:
        async with db_session_factory.begin() as session:
            await set_thread_model(
                session,
                tenant_id=ws.tenant_id,
                platform="web",
                thread_id=thread_key(thread.id),
                model=next_model,
                agent_id=ws.tenant_id,
            )
    for question in ("next question", "continue once", "continue twice"):
        async with db_session_factory.begin() as session:
            message, _ = await chat_store.insert_user_message(
                session,
                tenant_id=ws.tenant_id,
                thread_id=thread.id,
                message_id=uuid.uuid4(),
                content=question,
                blocks=WebMessageBlocks(),
            )
        await send()

    assert hits == ["sess_web_1", "sess_web_2", "sess_web_2", "sess_web_2"]
    assert transferred == (["sess_web_1"] if change_model else [])
    assert mounts == [[], []], "no conversation is given a memory store"
    async with db_session_factory() as session:
        live = await get_live_thread_session(
            session,
            tenant_id=ws.tenant_id,
            platform="web",
            thread_id=thread_key(thread.id),
            account_id=ws.person.account_id,
        )
    assert live is not None and live.effective_config is not None
    assert live.effective_config.memory_store_id is None
    assert live.effective_config.personal_memory_store_id is None
    assert not live.effective_config.shared_memory_read_only
    assert not live.effective_config.memory_read_only

    prompts = [
        "".join(block.get("text", "") for block in event["content"])
        for batch in sent
        for event in batch["events"]
        if event["type"] == "user.message"
    ]
    assert len(prompts) == 4
    assert "<previous_session" not in prompts[0], "a new chat has no earlier text to send"
    assert prompts[1].count("<previous_session ") == 1
    assert prompts[1].count(first_question) == 1 and AGENT_TEXT in prompts[1]
    assert all(first_question not in prompt for prompt in prompts[2:])


async def test_a_reply_carries_the_pages_its_turn_published(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    thread, message = await new_thread(db_session_factory, ws)
    async with db_session_factory.begin() as session:
        page = await artifact_store.publish(
            session,
            tenant_id=ws.tenant_id,
            agent_id=AGENT_ID,
            account_id=ws.person.account_id,
            is_admin=False,
            slug="poll",
            title="Poll",
            html="<p>vote</p>",
            change=PageChange(),
            origin=artifact_store.PublishOrigin("web", thread_key(thread.id), str(message.id)),
            new_link=False,
            now=NOW,
            limits=ArtifactPagesSettings(),
        )
        principal = await principal_of(session, ws.person, "member")

    with one_session():
        stream = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
        events = [event async for _, event in stream.segment(0)]
        await turns.drain(10)

    url = f"/a/{page.public_id}/poll"
    [card] = events[-1]["message"]["artifacts"]
    assert card == {
        "id": str(page.id),
        "title": "Poll",
        "url": url,
        "version": 1,
        "access": "workspace",
    }


@pytest.mark.parametrize(("chosen", "kept"), [(None, 12), ("25", 25)])
async def test_a_reseed_replays_as_many_earlier_messages_as_dm_history_depth_allows(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    chosen: str | None,
    kept: int,
) -> None:
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as session:
        if chosen is not None:
            await set_feature_value(
                session,
                tenant_id=ws.tenant_id,
                target=FeatureTarget("workspace"),
                key="dm_history_depth",
                value=chosen,
                set_by=None,
                surface="chat",
            )
        thread = await chat_store.create_thread(
            session,
            tenant_id=ws.tenant_id,
            person_id=ws.person.id,
            agent_id=AGENT_ID,
            agent_name=DEFAULT_AGENT_NAME,
            title="New chat",
        )
        for n in range(30):
            await chat_store.insert_user_message(
                session,
                tenant_id=ws.tenant_id,
                thread_id=thread.id,
                message_id=uuid.uuid4(),
                content=f"earlier {n}",
                blocks=WebMessageBlocks(),
            )
        message, _ = await chat_store.insert_user_message(
            session,
            tenant_id=ws.tenant_id,
            thread_id=thread.id,
            message_id=uuid.uuid4(),
            content="now",
            blocks=WebMessageBlocks(),
        )
        principal = await principal_of(session, ws.person, "member")
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    replayed: list[str] = []
    real = turns_module.run_prepared_turn

    async def spy(*args: Any, **kwargs: Any) -> Any:
        replayed.append(await kwargs["reseed_user_message"]())
        return await real(*args, **kwargs)

    with one_session(), patch.object(turns_module, "run_prepared_turn", spy):
        stream = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
        [_ async for _ in stream.segment(0)]
        await turns.drain(10)

    [history] = replayed
    assert history.count('<turn role="user">') == kept, "the workspace setting caps it"
    assert f"earlier {30 - kept}<" in history and f"earlier {29 - kept}<" not in history, (
        "the newest are kept"
    )


async def test_a_tool_call_streams_as_a_step(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    router = MARouter()
    router.add("GET", STREAM, lambda _r, _m: sse_response(_tool_script()))
    build_turn_router(str(ws.tenant_id), router=router)
    turns = build_turns(db_session_factory, router, tmp_path)

    with one_session():
        _, events = await _run(turns, db_session_factory, ws)

    steps = [e["step"] for e in events if e["type"] == "step"]
    assert steps and steps[-1]["id"] == "evt_tool" and steps[-1]["status"] == "done", events
    message = events[-1]["message"]
    assert message["content"] == "Spend rose." and message["steps"][0]["status"] == "done"


class _SpendAtToolCall(httpx.AsyncByteStream):
    """The tool script's stream, which first reads where a Daimon tool call made now
    would spend: the turn's origin is live only while the turn runs."""

    def __init__(self, spend: Callable[[], Awaitable[OriginSpend]], seen: list[OriginSpend]):
        self._spend, self._seen = spend, seen

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self._seen.append(await self._spend())
        yield sse_response(_tool_script()).content


@pytest.mark.parametrize(
    ("credential_session", "expected"),
    [
        ("web-chat-session", "attributed"),
        ("another-session", "unattributed"),
    ],
)
async def test_a_web_turns_tool_calls_spend_against_its_place_and_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    credential_session: str,
    expected: str,
) -> None:
    from daimon.testing.turn_fakes import read_running_origin

    ws = await funded_workspace(db_session_factory)
    seen: list[OriginSpend] = []
    # The Daimon MCP credential a tool call presents, as the server reads it.
    auth = AuthIdentity(
        account_id=ws.person.account_id,
        tenant_id=ws.tenant_id,
        role=Role.USER,
        platform="web",
        chat_agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT_ID),
        chat_session_id=credential_session,
    )

    async def spend() -> OriginSpend:
        origin = await read_running_origin(db_session_factory, ws.tenant_id, "web")
        assert (
            origin.direct_mention_message_id,
            origin.lease_holder,
            origin.door_release_revision,
        ) == (None, None, None), "a web message supplies no Discord gateway evidence"
        async with db_session_factory() as evidence_db:
            assert (
                await evidence_db.scalar(
                    text(
                        "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                        "FROM turn_origins WHERE id = :id"
                    ),
                    {"id": origin.id},
                )
                is True
            )
        return await origin_spend(db_session_factory, auth, str(origin.id))

    def stream(_request: Any, _match: Any) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=_SpendAtToolCall(spend, seen),
        )

    router = MARouter()
    router.add("GET", STREAM, stream)
    build_turn_router(str(ws.tenant_id), router=router)
    turns = build_turns(db_session_factory, router, tmp_path)
    session = ma_session(
        id=SESSION_ID,
        agent_id=AGENT_ID,
        environment_id=ENV_ID,
        metadata={"daimon_chat_session_id": "web-chat-session"},
    )

    with patch("daimon.core.turn.prepare.create_session", return_value=session):
        _, events = await _run(turns, db_session_factory, ws)

    assert events[-1]["message"]["content"] == "Spend rose.", events
    if expected == "attributed":
        assert seen == [OriginSpend(channel_id=place_of(ws.person.id), agent_id=AGENT_ID)], (
            "a tool call from the turn's own session counts toward its web place and agent"
        )
    else:
        assert seen == [OriginSpend()], "another session's credential is not attributed"


async def test_a_channel_bound_agent_is_refused_with_a_card(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as session:
        await set_access_policy(
            session,
            tenant_id=ws.tenant_id,
            policy=TenantAccessPolicy(agent_channel_pins={DEFAULT_AGENT_NAME: ("C1",)}),
        )
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    _, events = await _run(turns, db_session_factory, ws)

    card = events[-1]["message"]["card"]
    assert card["kind"] == "refusal" and "own channels" in card["title"], events


@pytest.mark.parametrize("continued", [False, True], ids=["new", "continued"])
async def test_a_turn_whose_publishing_hold_is_unavailable_says_what_to_do(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, continued: bool
) -> None:
    """A visitor's turn asks before publishing, and this install has no Daimon tools to bind.
    Admission finds that in a new chat, the bind in one that already runs on the provider."""
    member = await funded_workspace(db_session_factory)
    ws = Workspace(
        member.tenant_id, await visitor_of(db_session_factory, member, agent_ids=(AGENT_ID,))
    )
    await _exhaust(db_session_factory, ws, str(ws.person.id), spent=False)
    thread, message = await new_thread(db_session_factory, ws)
    async with db_session_factory.begin() as session:
        setting = await agent_backends.put_revision(
            session,
            tenant_id=ws.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT_ID),
            local=1,
            backend="openai",
            model="gpt-6-astra",
            digest="d",
            previous_local=None,
            agent_name=DEFAULT_AGENT_NAME,
            preview_digest="p",
        )
        if continued:
            place = ChannelRef(
                tenant_id=str(ws.tenant_id), platform="web", channel_id=place_of(ws.person.id)
            )
            revision = ConfigRevision.create(place, 1, backend_selection("openai"))
            await mux_state.put_config_revision(
                session, revision, origin="agent", agent_revision=setting
            )
            await mux_state.put_binding(
                session,
                ProviderBinding(
                    id="continued",
                    thread=ThreadRef(channel=place, thread_id=thread_key(thread.id)),
                    provider=revision.backend,
                    profile=revision.profile,
                    native_refs={"session": "earlier"},
                    generation=1,
                    config_revision=1,
                    legacy_account_id=str(ws.person.account_id),
                ),
                expected_generation=0,
            )
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    turns.deps = replace(turns.deps, channel_backends=True, agent_backends=True)

    events = await _answer(turns, db_session_factory, ws, thread, message)

    card = events[-1]["message"]["card"]
    assert (card["title"], card["help"]) == PUBLISHING_HOLD_LINES, events


@pytest.mark.parametrize("linked", [True, False], ids=["linked", "email_only"])
async def test_a_web_turns_page_card_knows_its_person_and_the_people_they_name(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, linked: bool
) -> None:
    """The person is the turn's own account, and a chat mention is the workspace's member."""
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as session:
        tenant = await tenants.get_tenant(session, ws.tenant_id)
        assert tenant is not None
        mate = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="444", tenant=tenant, account=mate
        )
        if linked:
            await make_platform_principal(
                session,
                platform="discord",
                external_id="d-ada",
                tenant=tenant,
                account=await accounts.get_account(session, ws.person.account_id),
            )
        await artifact_store.publish(
            session,
            tenant_id=ws.tenant_id,
            agent_id=AGENT_ID,
            account_id=ws.person.account_id,
            is_admin=False,
            slug="votes",
            title="Team votes",
            html="<html><body>Votes</body></html>",
            change=PageChange(access="people"),
            origin=None,
            new_link=False,
            now=datetime.now(UTC),
            limits=ArtifactPagesSettings(workspaces="*"),
        )
    async with db_session_factory() as session:
        principal = await principal_of(session, ws.person, "member")
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    admission = await admit(
        turns.deps,
        event_role_ids=None,
        tenant_id=ws.tenant_id,
        platform="web",
        external_user_id=principal.external_id,
        channel_id=place_of(ws.person.id),
        thread_id="web:thread",
        role=principal.role,
        now=datetime.now(UTC),
        requester_org=principal.org,
        surface=Surface.WEB,
        principal_platform=principal.platform,
        origin="chat",
    )

    call = ToolCall(
        tool_use_id="page",
        server_name="daimon-mcp",
        tool_name="artifact_publish",
        input={"slug": "votes", "people": ["<@444>"]},
    )
    card = await admitted_page_publish(db_session_factory, admission, call)

    assert card.title == "Team votes", "their own page"
    assert not card.beyond_team, "a named member is no guest"
    assert card.refusal is None, "their own message asks for it"

    async with db_session_factory.begin() as session:
        await artifact_store.publish(
            session,
            tenant_id=ws.tenant_id,
            agent_id=AGENT_ID,
            account_id=mate.id,
            is_admin=False,
            slug="theirs",
            title="Their page",
            html="<html><body>Theirs</body></html>",
            change=PageChange(),
            origin=None,
            new_link=False,
            now=datetime.now(UTC),
            limits=ArtifactPagesSettings(workspaces="*"),
        )
    opened = call.model_copy(update={"input": {"slug": "theirs", "access": "public"}})
    refused = await admitted_page_publish(db_session_factory, admission, opened)
    assert refused.refusal == "Ask the owner or an admin.", "a member may not open it"

    grant = admission.grant
    assert grant is not None
    for changed, why in (
        # A page's own ask box, or any wake: nobody's message.
        ({"human_invocation": human_invocation("page", True)}, "Only a person in this"),
        ({"asked_by": "agent_asking"}, "You are helping another agent"),
    ):
        nobody = replace(admission, grant=replace(grant, **changed))
        # A page the call names badly is refused the same way, not put on a card.
        for slug in ({"slug": "votes"}, {}, {"slug": 7}):
            named = call.model_copy(update={"input": slug})
            refused = await admitted_page_publish(db_session_factory, nobody, named)
            assert refused.refusal is not None and refused.refusal.startswith(why), named


async def test_stop_saves_the_reply_as_stopped(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    started = asyncio.Event()

    async def run_until_stopped(*_args: object, **kw: Any) -> SimpleNamespace:
        await kw["lifecycle"].on_render(TurnState(content=[TextBlock(kind="text", text="Half")]))
        started.set()
        await kw["cancel"].wait()
        return SimpleNamespace(state=TurnState(), mapping_id=None)

    with one_session(), patch("daimon.adapters.web.turns.run_prepared_turn", run_until_stopped):
        thread, message = await new_thread(db_session_factory, ws)
        async with db_session_factory() as session:
            principal = await principal_of(session, ws.person, "member")
        stream = turns.start(person=ws.person, principal=principal, thread=thread, message=message)
        await started.wait()
        assert await turns.stop(thread.id, "x"), "a running turn can be stopped"
        events = [event async for _, event in stream.segment(0)]
        await turns.drain(10)

    message_json = events[-1]["message"]
    assert message_json["stopped"] is True and message_json["content"] == "Half", events
    assert await turns.stop(thread.id, "x") is False, "nothing left to stop"


async def _recorded(factory: async_sessionmaker[AsyncSession], ws: Workspace) -> list[Any]:
    async with factory() as session:
        return await usage_events.list_for_tenant(session, tenant_id=ws.tenant_id)


async def _exhaust(
    factory: async_sessionmaker[AsyncSession], ws: Workspace, subject_id: str, *, spent: bool = True
) -> None:
    """A $1 allowance for `subject_id`, spent when asked (a $5 call at the 2x markup)."""
    async with factory.begin() as session:
        await spend_allowances.create_allowance(
            session,
            tenant_id=ws.tenant_id,
            subject_kind="person",
            subject_id=subject_id,
            agent_id=None,
            amount_usd=Decimal(1),
            window="month",
            starts_at=datetime.now(UTC) - timedelta(minutes=1),
        )
        if spent:
            await usage_events.record(
                session,
                tenant_id=ws.tenant_id,
                platform_user_id=subject_id,
                managed_session_id="earlier",
                model="claude-opus-4-7",
                model_usage=ma_model_usage(input_tokens=1_000_000, output_tokens=0),
                event_id="evt-earlier",
                agent_id=AGENT_ID,
            )


async def test_an_exhausted_allowance_refuses_the_turn_before_a_session_starts(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    await _exhaust(db_session_factory, ws, str(ws.person.id))
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        _, events = await _run(turns, db_session_factory, ws)

    card = events[-1]["message"]["card"]
    assert card["kind"] == "refusal", events
    assert card["title"] == "Your credit has run out.", card
    assert card["help"] == "Ask an admin to add credit.", card
    assert [e.event_id for e in await _recorded(db_session_factory, ws)] == ["evt-earlier"], (
        "no model call was made or billed"
    )


async def test_an_allowance_on_another_person_does_not_refuse(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    await _exhaust(db_session_factory, ws, str(uuid.uuid4()))
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        _, events = await _run(turns, db_session_factory, ws)

    assert events[-1]["message"]["content"] == AGENT_TEXT, events


async def test_a_web_turn_is_recorded_under_the_person_and_agent(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        await _run(turns, db_session_factory, ws)

    [row] = await _recorded(db_session_factory, ws)
    assert row.platform_user_id == str(ws.person.id), "a web-only person is their own id"
    assert row.agent_id == AGENT_ID


async def test_a_linked_member_is_recorded_and_gated_as_their_chat_account(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as session:
        await make_platform_principal(
            session,
            platform="discord",
            external_id="d-ada",
            tenant=await tenants.get_tenant(session, ws.tenant_id),
            account=await accounts.get_account(session, ws.person.account_id),
        )
    await _exhaust(db_session_factory, ws, "d-ada", spent=False)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        _, first = await _run(turns, db_session_factory, ws)
    [row] = await _recorded(db_session_factory, ws)
    assert row.platform_user_id == "d-ada", "usage follows the linked chat id"
    assert first[-1]["message"]["content"] == AGENT_TEXT, first

    async with db_session_factory.begin() as session:
        await usage_events.record(
            session,
            tenant_id=ws.tenant_id,
            platform_user_id="d-ada",
            managed_session_id="more",
            model="claude-opus-4-7",
            model_usage=ma_model_usage(input_tokens=1_000_000, output_tokens=0),
            event_id="evt-more",
            agent_id=AGENT_ID,
        )
    with one_session():
        _, second = await _run(turns, db_session_factory, ws, "again")
    assert second[-1]["message"]["card"]["title"] == "Your credit has run out.", second


@pytest.mark.parametrize(
    ("kind", "change", "inputs", "said"),
    [
        ("member", "none", 1, AGENT_TEXT),
        ("member", "unlisted", 1, AGENT_TEXT),
        ("member", "linked", 1, AGENT_TEXT),
        ("member", "suspended", 0, ""),
        ("member", "left", 0, ""),
        ("visitor", "none", 1, AGENT_TEXT),
        ("visitor", "suspended", 0, ""),
    ],
)
async def test_a_turn_sends_nothing_for_a_person_who_is_no_longer_here(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    kind: str,
    change: str,
    inputs: int,
    said: str,
) -> None:
    """The change comes after every earlier check: the stream is open, the message not sent."""
    ws = await funded_workspace(db_session_factory)
    person = ws.person
    if kind == "visitor":
        person = await visitor_of(db_session_factory, ws)
        await _exhaust(db_session_factory, ws, str(person.id), spent=False)
    opened: list[str] = []
    sent: list[dict[str, Any]] = []
    router = build_turn_router(str(ws.tenant_id), sent_event_bodies=sent)

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/events/stream"):
            opened.append(request.url.path)
            await person_becomes(db_session_factory, person, change)
        return router.dispatch(request)

    turns = build_turns(db_session_factory, router, tmp_path, handler)
    with one_session():
        _, events = await _run(turns, db_session_factory, Workspace(ws.tenant_id, person))

    assert len(opened) == 1, "the turn got as far as its stream"
    assert (len(sent), events[-1]["message"]["content"]) == (inputs, said)


async def test_a_visitor_chats_in_a_place_no_one_else_shares(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    first = await visitor_of(db_session_factory, ws)
    second = await visitor_of(db_session_factory, ws)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with one_session():
        await _run(turns, db_session_factory, Workspace(ws.tenant_id, first))
        _, member = await _run(turns, db_session_factory, ws)

    async def shared(place: str) -> bool:
        async with db_session_factory() as db:
            return await is_channel_shared(
                db, tenant_id=ws.tenant_id, platform="web", channel_id=place
            )

    assert await shared(place_of(first.id)), "a visitor's turn marks their own place shared"
    assert not await shared(place_of(second.id)), "another visitor's place stays unshared"
    assert not await shared("web"), "there is no one place for every web chat"
    assert not await shared(place_of(ws.person.id)), "a member's place is not shared"
    assert member[-1]["message"]["content"] == AGENT_TEXT, "and a member's turn is not held"


async def test_a_visitor_with_a_linked_chat_account_still_runs_as_their_web_id(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ws = await funded_workspace(db_session_factory)
    visitor = await visitor_of(db_session_factory, ws)
    async with db_session_factory.begin() as session:
        await make_platform_principal(
            session,
            platform="discord",
            external_id="d-guest",
            tenant=await tenants.get_tenant(session, ws.tenant_id),
            account=await accounts.get_account(session, visitor.account_id),
        )
    async with db_session_factory() as session:
        principal = await principal_of(session, visitor, "visitor")

    assert (principal.platform, principal.external_id) == ("web", str(visitor.id)), (
        "a guest never takes a chat identity"
    )


async def _reasons(
    factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> list[TerminationReason]:
    """The reasons recorded for the workspace's turns, once the background write lands."""
    for _ in range(50):
        async with factory() as session:
            rows = await turn_outcomes.list_for_tenant(session, tenant_id)
        if rows:
            return [r.reason for r in rows]
        await asyncio.sleep(0.1)
    return []


async def test_a_turn_that_ends_in_an_error_is_recorded_as_failed(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    async def errors(*_args: object, **_kw: Any) -> SimpleNamespace:
        return SimpleNamespace(
            state=TurnState(error=TurnError(kind="upstream", message="boom")),
            ma_session_id="s",
            mapping_id=None,
        )

    with one_session(), patch("daimon.adapters.web.turns.run_prepared_turn", errors):
        _, events = await _run(turns, db_session_factory, ws)

    assert events[-1]["message"]["card"]["title"], "the person sees a card saying it failed"
    assert await _reasons(db_session_factory, ws.tenant_id) == [TerminationReason.UPSTREAM], (
        "the turn is recorded as an upstream failure, not a quiet success"
    )


async def test_a_chat_that_moved_to_a_new_session_is_free_once_it_has_answered(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The first session is gone when the question reaches it: the turn answers on another."""
    ws = await funded_workspace(db_session_factory)
    hits: list[str] = []
    router = MARouter()
    router.add(
        "GET", r"/v1/sessions/sess_web_1/events/stream", lambda _r, _m: not_found_response("gone")
    )
    build_turn_router(str(ws.tenant_id), stream_hits=hits, router=router)
    created: list[str] = []

    def create(request: httpx.Request, _: Any) -> httpx.Response:
        created.append(f"sess_web_{len(created) + 1}")
        body = json_body(request)
        session = ma_session(
            id=created[-1], agent_id=AGENT_ID, environment_id=ENV_ID, metadata=body["metadata"]
        )
        return httpx.Response(200, json=session.model_dump(mode="json"))

    router.add("POST", "/v1/sessions", create)
    turns = build_turns(db_session_factory, router, tmp_path)
    assert turns.deps.settings is not None
    turns.deps.settings.anthropic.api_key = SecretStr("test")

    thread, events = await _run(turns, db_session_factory, ws)

    assert events[-1]["message"]["content"] == AGENT_TEXT
    assert (created, hits) == (["sess_web_1", "sess_web_2"], ["sess_web_2"])
    async with db_session_factory() as session:
        live = await get_live_thread_session(
            session,
            tenant_id=ws.tenant_id,
            platform="web",
            thread_id=thread_key(thread.id),
            account_id=ws.person.account_id,
        )
        marked = await list_orphaned_turns(session, platform="web")
    assert live is not None and live.ma_session_id == "sess_web_2"
    assert [(row.ma_session_id, row.active_turn_message_id) for row in marked] == []


@pytest.mark.parametrize("answering", [False, True], ids=["before the reply", "during it"])
@pytest.mark.parametrize(
    ("error", "words"),
    [
        (
            ProviderError("overloaded", retryable=True),
            ("Daimon's AI service is busy.", "Try again in a minute."),
        ),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="insufficient_quota"),
            (
                "Daimon's account with its AI provider is out of credit.",
                "Ask whoever runs Daimon to top it up.",
            ),
        ),
    ],
    ids=["busy", "no credit"],
)
async def test_a_turn_the_ai_service_refuses_says_why(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    error: ProviderError,
    words: tuple[str, str],
    answering: bool,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    ended = SimpleNamespace(
        state=TurnState(error=TurnError(kind="upstream", cause=error)),
        ma_session_id="s",
        mapping_id=None,
    )
    failing = (
        patch("daimon.adapters.web.turns.run_prepared_turn", AsyncMock(return_value=ended))
        if answering
        else patch("daimon.adapters.web.turns.bind_session", AsyncMock(side_effect=error))
    )
    with one_session(), failing:
        _, events = await _run(turns, db_session_factory, ws)

    card = events[-1]["message"]["card"]
    assert (card["title"], card["help"]) == words


async def test_a_turn_shed_by_a_full_queue_is_recorded(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)

    with patch.object(turns.queue, "admit", return_value=None):
        _, events = await _run(turns, db_session_factory, ws)

    assert events[-1]["message"]["card"]["kind"] == "refusal", "the person is told it is busy"
    assert await _reasons(db_session_factory, ws.tenant_id) == [
        TerminationReason.ADMISSION_CONCURRENCY_SHED
    ], "the shed turn leaves an outcome row, as on the other platforms"
