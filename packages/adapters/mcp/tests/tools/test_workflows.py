"""Workflow tools: drafts edit against a revision and an agent key cannot publish."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import daimon.adapters.mcp.tools.workflows as tools
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    Settings,
    WebSettings,
)
from daimon.core.posted_controls import PostedCard
from daimon.core.routine_service import PlacementUnchecked
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_runs import get_run
from daimon.core.stores.workflows import get_workflow, merge_state, set_status
from daimon.core.web_links import WebLinks
from daimon.core.workflows import chat_cards, run_views, views
from daimon.core.workflows.chat_cards import ChatPlace, Presser
from daimon.core.workflows.edits import AddNode, Connect
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.workflows import make_world
from fastmcp.exceptions import ToolError
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity

_create = tools._create_workflow_impl  # pyright: ignore[reportPrivateUsage]
_edit = tools._edit_workflow_draft_impl  # pyright: ignore[reportPrivateUsage]
_publish = tools._publish_workflow_impl  # pyright: ignore[reportPrivateUsage]
_validate = tools._validate_workflow_impl  # pyright: ignore[reportPrivateUsage]
_run = tools._run_workflow_impl  # pyright: ignore[reportPrivateUsage]
_clear_state = tools._clear_workflow_state_impl  # pyright: ignore[reportPrivateUsage]


def _runtime(sessionmaker: async_sessionmaker[AsyncSession]) -> McpRuntime:
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            "features": {"workflows": "on"},
        }
    )
    return McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(),  # type: ignore[arg-type]
        settings=settings,
        deployment_default=DeploymentDefault(),
    )


async def _person(
    sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession, **fields: Any
) -> tuple[McpRuntime, AuthIdentity]:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session)
    await db_session.commit()  # the tools open their own transactions
    auth = auth_identity(account.id, tenant.id, role=Role.USER, platform="discord", **fields)
    return _runtime(sessionmaker), auth


async def test_unavailable_discord_membership_leaves_workflow_destination_unchecked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tools, "resolve_place", AsyncMock(side_effect=ToolFailedForNow("Try again."))
    )
    auth = auth_identity(uuid.uuid4(), uuid.uuid4(), platform="discord", platform_user_id="42")
    check = tools._destinations(MagicMock(), auth)
    assert check is not None
    with pytest.raises(PlacementUnchecked, match="Try again"):
        await check("thread", "123")


async def test_edit_workflow_draft_when_edits_add_and_connect_nodes_then_the_revision_moves(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    runtime, auth = await _person(committing_sessionmaker, db_session)
    made = await _create(runtime, auth, name="Tidy", template=None, spec=None)
    revision = made["draft"]["revision"]

    saved = await _edit(
        runtime,
        auth,
        workflow_id=uuid.UUID(made["id"]),
        base_revision=revision,
        edit_list=[
            AddNode(op="add_node", id="step", node={"kind": "finish", "title": "Also done"}),
            Connect(op="connect", from_node="step", to="done"),
        ],
        spec=None,
    )

    assert saved["revision"] == revision + 1, "a saved edit is the next revision"
    check = await _validate(runtime, auth, uuid.UUID(made["id"]), None)
    assert isinstance(check["errors"], list), "the draft validates after the edit"


async def test_publish_workflow_when_it_needs_no_grants_goes_live_without_an_admin(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    _, auth = await _person(committing_sessionmaker, db_session)
    runtime = _runtime(async_sessionmaker(bind=db_session.bind, expire_on_commit=False))
    tenant = await get_tenant(db_session, auth.tenant_id)
    account = await get_account(db_session, auth.account_id)
    await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant, account=account
    )
    await db_session.commit()
    made = await _create(runtime, auth, name="Tidy", template=None, spec=None)
    published = await _publish(runtime, auth, uuid.UUID(made["id"]), "")
    assert published["status"] == "live", "a member publishes it without an admin"


async def test_edit_workflow_draft_when_the_revision_is_stale_names_the_current_one(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    runtime, auth = await _person(committing_sessionmaker, db_session)
    made = await _create(runtime, auth, name="Tidy", template=None, spec=None)
    spec: dict[str, Any] = {**made["draft"]["spec"], "goal": "Newer"}
    await _edit(
        runtime,
        auth,
        workflow_id=uuid.UUID(made["id"]),
        base_revision=made["draft"]["revision"],
        edit_list=None,
        spec=spec,
    )

    with pytest.raises(ToolError, match=r"revision 2"):
        await _edit(
            runtime,
            auth,
            workflow_id=uuid.UUID(made["id"]),
            base_revision=made["draft"]["revision"],
            edit_list=[],
            spec=None,
        )


async def _name(db: AsyncSession, tenant_id: uuid.UUID, user: str) -> None:
    """`user` shows by that name."""
    names = {user: KnownName(display_name=user)}
    await upsert_user_names(db, tenant_id=tenant_id, platform="discord", names=names)


async def test_an_agent_keys_publish_waits_for_a_person_who_decides_it(
    db_session: AsyncSession,
) -> None:
    hook = {"triggers": [{"id": "hook", "kind": "webhook"}]}
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", spec_fields=hook)
    tenant = await get_tenant(db_session, world.tenant_id)
    owner = await get_account(db_session, world.owner)
    await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant, account=owner
    )
    await _name(db_session, world.tenant_id, "u1")
    admin = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="a1", tenant=tenant, account=admin
    )
    await db_session.commit()
    runtime = _runtime(world.sm)
    asker = auth_identity(world.owner, world.tenant_id, role=Role.USER, platform="discord")
    key = replace(asker, agent_id=uuid.uuid4())

    asked = await _publish(runtime, key, world.workflow_id, "")

    assert asked["status"] == "waiting", asked
    assert asked["message"] == (
        "T: waiting for u1 to approve. You get a private message with the answer."
    ), asked
    shown = await tools._get_workflow_impl(runtime, asker, world.workflow_id)  # pyright: ignore[reportPrivateUsage]
    assert shown["pending_publish_request"]["told"] == views.TOLD_BY_DM, shown
    decider = auth_identity(admin.id, world.tenant_id)  # outside chat, so it decides
    (request,) = await tools._list_publish_requests_impl(runtime, decider)  # pyright: ignore[reportPrivateUsage]
    assert request["workflow"]["name"] == "T" and request["grants"], request
    assert await tools._list_publish_requests_impl(runtime, asker) == [request], "the owner too"  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(ToolError, match="needs a person"):
        await tools._decide_publish_request_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, key, uuid.UUID(request["id"]), True, ""
        )
    decided = await tools._decide_publish_request_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, decider, uuid.UUID(request["id"]), True, "Sign it next time."
    )
    assert decided["status"] == "approved" and decided["version"] == 2, decided
    shown = await tools._get_workflow_impl(runtime, asker, world.workflow_id)  # pyright: ignore[reportPrivateUsage]
    answer = shown["decided_publish_request"]
    assert (answer["status"], answer["comment"]) == ("approved", "Sign it next time."), answer
    assert answer["decided_by"]["id"] == str(admin.id), answer


async def _pending_request(
    db_session: AsyncSession,
) -> tuple[Any, McpRuntime, AuthIdentity, AuthIdentity, dict[str, Any]]:
    """A publish request of the owner's agent key; an editor (u1) who may not decide it and an
    admin (a1) who may, both in a Discord turn."""
    hook = {"triggers": [{"id": "hook", "kind": "webhook"}]}
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", spec_fields=hook)
    tenant = await get_tenant(db_session, world.tenant_id)
    admin = await make_account(db_session, tenant=tenant)
    await set_role(db_session, admin.id, Role.ADMIN)
    owner = await get_account(db_session, world.owner)
    editor = await make_account(db_session, tenant=tenant)
    flow = {"tenant_id": world.tenant_id, "workflow_id": world.workflow_id}
    await workflows_store.update_settings(db_session, **flow, visibility="shared")
    await workflows_store.set_access(
        db_session, **flow, role="editor", granted_by=world.owner, account_id=editor.id
    )
    for user, account in (("o1", owner), ("u1", editor), ("a1", admin)):
        await make_platform_principal(
            db_session, platform="discord", external_id=user, tenant=tenant, account=account
        )
    await _name(db_session, world.tenant_id, "o1")
    await db_session.commit()
    runtime = _runtime(world.sm)
    key = auth_identity(world.owner, world.tenant_id, role=Role.USER, platform="discord")
    await _publish(runtime, replace(key, agent_id=uuid.uuid4()), world.workflow_id, "")
    other = auth_identity(editor.id, world.tenant_id, role=Role.USER, platform="discord")
    decider = auth_identity(admin.id, world.tenant_id, platform="discord")
    (request,) = await tools._list_publish_requests_impl(runtime, decider)  # pyright: ignore[reportPrivateUsage]
    return world, runtime, other, decider, request


async def test_in_a_chat_turn_whose_origin_is_unreadable_deciding_a_request_decides_nothing(
    db_session: AsyncSession,
) -> None:
    """A chat caller never decides in text, also when its thread cannot be found."""
    _, runtime, _, decider, request = await _pending_request(db_session)
    in_turn = replace(decider, chat_session_id="s1")
    with pytest.raises(ToolError, match="nothing was decided"):
        await tools._decide_publish_request_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, in_turn, uuid.UUID(request["id"]), True, ""
        )
    (still,) = await tools._list_publish_requests_impl(runtime, decider)  # pyright: ignore[reportPrivateUsage]
    assert still["status"] == "pending", still
    # A hub identity has a platform but no chat session: its person decides directly.
    decided = await tools._decide_publish_request_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, decider, uuid.UUID(request["id"]), True, ""
    )
    assert decided["status"] == "approved", decided


async def test_in_a_chat_turn_whose_origin_is_unreadable_publish_and_live_run_do_nothing(
    db_session: AsyncSession,
) -> None:
    """Chat starts a publish or a live run only on a press; a thread that cannot be read
    leaves both unchanged, and a test run stays direct."""
    world = await make_world(db_session, {"done": {"kind": "finish"}}, "done")
    runtime = _runtime(world.sm)
    auth = auth_identity(
        world.owner, world.tenant_id, role=Role.USER, platform="discord", chat_session_id="s1"
    )
    with pytest.raises(ToolError, match="nothing was published"):
        await _publish(runtime, auth, world.workflow_id, "")
    with pytest.raises(ToolError, match="nothing was started"):
        await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=False)
    runs = await tools._list_workflow_runs_impl(runtime, auth, world.workflow_id, 10)  # pyright: ignore[reportPrivateUsage]
    assert runs == [], "no live run started"
    test_run = await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=True)
    assert test_run["id"], test_run


async def test_in_a_chat_turn_deciding_a_request_posts_its_card_for_the_admin_to_press(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Text the agent read never decides: the admin's own press on the card does."""
    world, runtime, other, decider, request = await _pending_request(db_session)
    posted: list[PostedCard] = []

    async def chat_origin(*_: object) -> object:
        return SimpleNamespace(platform="discord", thread_id="7", parent_channel_id="6")

    async def post(*_: object, card: PostedCard, **__: object) -> str:
        posted.append(card)
        return "9"

    monkeypatch.setattr(tools, "_chat_origin", chat_origin)
    monkeypatch.setattr(tools, "post_own_card", post)
    with pytest.raises(ToolError, match="Only the workflow's owner or an admin"):
        await tools._decide_publish_request_impl(runtime, other, uuid.UUID(request["id"]), True, "")  # pyright: ignore[reportPrivateUsage]
    asked = await tools._decide_publish_request_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, decider, uuid.UUID(request["id"]), True, ""
    )
    assert asked["message"] == tools.REQUEST_CARD, asked
    (card,) = posted
    assert [b.label for b in card.buttons] == ["Decline", "Approve"], card
    (still,) = await tools._list_publish_requests_impl(runtime, decider)  # pyright: ignore[reportPrivateUsage]
    assert still["status"] == "pending", "nothing is decided until the press"
    async with world.sm() as session:
        row = await publish_requests.get_request(
            session, tenant_id=world.tenant_id, request_id=uuid.UUID(request["id"])
        )
    assert row is not None and row.cards == [ChatPlace("discord", "7", "9").ref()], "followed"

    async def press(user: str) -> chat_cards.Pressed:
        return await chat_cards.press(
            world.sm,
            world.settings,
            presser=Presser(world.tenant_id, "discord", user, channel_id="6", thread_id="7"),
            custom_id=card.buttons[-1].custom_id or "",
            place=ChatPlace("discord", "7", "9"),
            links=_no_links,
        )

    refused = await press("u1")
    assert refused.say == "Only the workflow's owner or an admin can decide this. Ask o1.", refused
    pressed = await press("a1")
    assert (
        pressed.say is None
        and pressed.card is not None
        and pressed.card.headline == "✅ T: version 2 is live"
    )


async def _no_links(*_: object) -> None:
    return None


async def test_in_a_chat_turn_publish_and_runs_answer_with_cards(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, {"done": {"kind": "finish"}}, "done")
    runtime = McpRuntime(
        session_factory=world.sm,
        client=MagicMock(),  # type: ignore[arg-type]
        settings=world.settings,
        deployment_default=DeploymentDefault(),
    )
    auth = auth_identity(world.owner, world.tenant_id, role=Role.USER, platform="discord")
    origin = SimpleNamespace(platform="discord", thread_id="7", parent_channel_id="6")
    posted: list[PostedCard] = []

    async def chat_origin(*_: object) -> object:
        return origin

    async def post(*_: object, card: PostedCard, **__: object) -> str:
        posted.append(card)
        return "9"

    monkeypatch.setattr(tools, "_chat_origin", chat_origin)
    monkeypatch.setattr(tools, "post_own_card", post)

    waiting = await _publish(runtime, auth, world.workflow_id, "")
    assert waiting["status"] == "waiting" and posted[-1].headline.startswith("📝")
    asked = await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=False)
    assert asked["status"] == "waiting", "a live run from chat waits for the press on its card"
    assert [b.label for b in posted[-1].buttons][0] == "Run"
    ran = await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=True)
    assert "Test run 1" in posted[-1].headline, "a test run shows its run card"
    async with world.sm() as session:
        run = await get_run(session, uuid.UUID(ran["id"]))
    assert run is not None and run.triggered_by["card"] == ChatPlace("discord", "7", "9").ref()


async def test_in_a_chat_turn_a_card_links_the_web_only_where_the_turn_is_aware(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, {"done": {"kind": "finish"}}, "done")
    runtime = McpRuntime(
        session_factory=world.sm,
        client=MagicMock(),  # type: ignore[arg-type]
        settings=world.settings,
        deployment_default=DeploymentDefault(),
    )
    auth = auth_identity(world.owner, world.tenant_id, role=Role.USER, platform="discord")
    posted: list[PostedCard] = []
    on = WebLinks.from_settings(WebSettings(public_url="https://app.example.com"))  # type: ignore[call-arg]
    assert on is not None
    aware = [True]

    async def chat_origin(*_: object) -> object:
        return SimpleNamespace(platform="discord", thread_id="7", parent_channel_id="6")

    async def post(*_: object, card: PostedCard, **__: object) -> str:
        posted.append(card)
        return "9"

    async def links(*_: object) -> object:
        return on.for_tenant(world.tenant_id, admin=False) if aware[0] else None

    monkeypatch.setattr(tools, "_chat_origin", chat_origin)
    monkeypatch.setattr(tools, "post_own_card", post)
    monkeypatch.setattr(tools, "tenant_links", links)
    for aware[0], shown in ((True, True), (False, False)):
        await _publish(runtime, auth, world.workflow_id, "")
        await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=False)
        for card in posted[-2:]:
            assert ("Open in web" in [b.label for b in card.buttons]) is shown, (aware, card)


async def test_a_workflow_made_in_chat_records_where_and_an_unreadable_source_stays_unknown(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessionmaker = committing_sessionmaker
    runtime, auth = await _person(sessionmaker, db_session, chat_session_id="s1")
    origin: list[object] = [SimpleNamespace(thread_id="777", parent_channel_id="6")]

    async def chat_origin(*_: object) -> object:
        return origin[0]

    monkeypatch.setattr(tools, "_chat_origin", chat_origin)

    async def made_in(who: AuthIdentity) -> object:
        created = await _create(runtime, who, name="Flow", template=None, spec=None)
        async with sessionmaker() as session:
            row = await get_workflow(
                session, tenant_id=who.tenant_id, workflow_id=uuid.UUID(created["id"])
            )
        assert row is not None
        return row.made_in

    assert await made_in(auth) == {"known": True, "channel_id": "6", "thread_id": "777"}
    origin[0] = None
    assert await made_in(auth) == {"known": False, "channel_id": None, "thread_id": None}, (
        "a chat turn whose origin cannot be read posts nothing by DM"
    )
    outside = replace(auth, chat_session_id=None)
    assert await made_in(outside) == {"known": True, "channel_id": None, "thread_id": None}


async def test_clear_workflow_state_when_the_owner_asks_empties_what_runs_saved(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    runtime, auth = await _person(committing_sessionmaker, db_session)
    made = await _create(runtime, auth, name="Tidy", template=None, spec=None)
    workflow_id = uuid.UUID(made["id"])
    async with committing_sessionmaker.begin() as session:
        await merge_state(
            session,
            tenant_id=auth.tenant_id,
            workflow_id=workflow_id,
            patch={"seen": 1},
            now=datetime.now(UTC),
        )

    cleared = await _clear_state(runtime, auth, workflow_id)

    assert cleared["state"] == {}, "what runs saved is gone"


async def test_clear_workflow_state_when_there_is_no_such_workflow_says_so_plainly(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    runtime, auth = await _person(committing_sessionmaker, db_session)

    with pytest.raises(ToolError, match="is gone"):
        await _clear_state(runtime, auth, uuid.uuid4())


async def test_run_workflow_when_it_is_paused_says_to_resume_it(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"done": {"kind": "finish"}}, "done")
    runtime = McpRuntime(
        session_factory=world.sm,
        client=MagicMock(),  # type: ignore[arg-type]
        settings=world.settings,
        deployment_default=DeploymentDefault(),
    )
    auth = auth_identity(world.owner, world.tenant_id, role=Role.USER)
    async with world.sm.begin() as session:
        await set_status(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, status="paused"
        )
    with pytest.raises(ToolError, match=r"This workflow is paused\. Resume it to run it\."):
        await _run(runtime, auth, workflow_id=world.workflow_id, inputs={}, test=False)


def test_get_workflow_run_lists_who_an_ask_waits_on_and_who_answered() -> None:
    """An item's ask names its people, each answer so far, and when it times out."""
    ann, bo = views.Person(id="a", name="Ann"), views.Person(id="b", name="Bo")
    wait = run_views.RunWait(
        id="w",
        kind="approval",
        status="waiting",
        addressees=[ann, bo],
        opened_at="2026-01-01T00:00:00Z",
        expires_at="2026-01-06T00:00:00Z",
        answers=[run_views.WaitAnswer(by=ann, decision="approve", at="2026-01-02T00:00:00Z")],
    )
    step = run_views.StepRun(
        key="ask[0]", node="ask", visit=1, item={"index": 0, "label": "v1.2"},
        status="waiting", wait=wait,
    )  # fmt: skip
    line = tools._step_line(step)  # pyright: ignore[reportPrivateUsage]
    assert line["item"] == "v1.2" and line["ask"] == {
        "status": "waiting",
        "asked": ["Ann", "Bo"],
        "answers": [{"by": "Ann", "answer": "approve", "at": "2026-01-02T00:00:00Z"}],
        "expires_at": "2026-01-06T00:00:00Z",
    }, f"the ask reads who to chase and when it ends: {line}"


def test_get_workflow_run_says_what_a_declined_or_timed_out_item_answered() -> None:
    """The item's step succeeded, as its answer is its output; the line says what it was."""
    wait = run_views.RunWait(
        id="w", kind="approval", status="timed_out", addressees=[], opened_at="", expires_at=None
    )
    step = run_views.StepRun(
        key="ask[0]", node="ask", visit=1, item={"index": 0, "label": "Ann"},
        status="succeeded", wait=wait,
    )  # fmt: skip
    step.answer = run_views.item_answer(
        step, {"nodes": {"ask": {"kind": "for_each", "do": {"kind": "approval"}}}}
    )
    line = tools._step_line(step)  # pyright: ignore[reportPrivateUsage]
    assert (line["status"], line["answer"]) == ("succeeded", "Timed out"), line
