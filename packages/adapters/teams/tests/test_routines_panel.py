"""The `routines` panel, driven through the real SDK route: command, buttons, create dialog.

Only the outbound Bot Framework transport and the MA agent listing are faked.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Coroutine
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.adapters.teams import routines_panel
from daimon.adapters.teams.card import notice_adaptive_card
from daimon.adapters.teams.card_actions import Actor
from daimon.adapters.teams.http_service import TeamsHttpService
from daimon.adapters.teams.routines_panel import ADMIN_ONLY, GONE, NOT_OWNER, RoutinesPanel
from daimon.core import routine_service
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import get_routine, list_routines_for_tenant
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.testing.builders import new_routine
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    ENTRA_TENANT_ID,
    OTHER_AAD_OBJECT_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_card_action,
    make_invoke,
    make_message_activity,
    notice_text,
    post_activity,
    running_service,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


def _agents(request: httpx.Request) -> httpx.Response:
    if request.method == "GET" and request.url.path == "/v1/agents":
        agent = ma_agent(tenant_id=TENANT, name="daimon")
        return list_response([agent.model_dump(mode="json")])
    return httpx.Response(404, json={"error": f"unhandled {request.url.path}"})


def _running(
    db_factory: async_sessionmaker[AsyncSession], fake: TeamsApiFake, admins: tuple[str, ...] = ()
) -> AbstractAsyncContextManager[TeamsHttpService]:
    anthropic = build_fake_anthropic(_agents)
    runtime = build_teams_runtime(db_factory, anthropic=anthropic, admins=admins)
    return running_service(runtime, fake)


def _click(
    op: str, routine: RoutineRow | None = None, *, user: str = AAD_OBJECT_ID
) -> dict[str, object]:
    extra = {"routine": str(routine.id)} if routine is not None else {}
    return make_card_action("routines", op, user=user, **extra)


async def _routine(
    db_factory: async_sessionmaker[AsyncSession], *, owner: str, message: str
) -> RoutineRow:
    async with db_factory.begin() as session:
        return await new_routine(
            session,
            TENANT,
            created_by_user_id=owner,
            agent_id="agent_1",
            cron_expr="0 9 * * *",
            trigger_message=message,
            next_fire_at=datetime(2030, 1, 1, tzinfo=UTC),
        )


async def _load(db_factory: async_sessionmaker[AsyncSession], row: RoutineRow) -> RoutineRow | None:
    async with db_factory() as session:
        return await get_routine(session, row.id, tenant_id=TENANT)


async def test_a_member_sees_only_their_own_routines(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    mine = await _routine(db_session_factory, owner=AAD_OBJECT_ID, message="my standup")
    await _routine(db_session_factory, owner=OTHER_AAD_OBJECT_ID, message="their digest")
    async with _running(db_session_factory, teams_api_fake) as service:
        await post_activity(service, make_message_activity(text="routines"))
        await service.turns.drain(timeout=30)

    card = json.dumps(teams_api_fake.activity_requests[-1].body)
    assert "my standup" in card and str(mine.id) in card, "the creator manages their own"
    assert "their digest" not in card, "another person's routine is not listed"
    assert "New routine" not in card, "only an admin is offered create"
    assert "Move to a workflow" not in card, "only an admin may move a routine"
    assert "Legacy" in card, "the panel says routines are legacy"


async def test_an_admin_sees_and_manages_every_routine(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    theirs = await _routine(db_session_factory, owner=OTHER_AAD_OBJECT_ID, message="their digest")
    async with _running(db_session_factory, teams_api_fake, admins=(AAD_OBJECT_ID,)) as service:
        await post_activity(service, make_message_activity(text="routines"))
        await service.turns.drain(timeout=30)

    card = json.dumps(teams_api_fake.activity_requests[-1].body)
    assert "their digest" in card and str(theirs.id) in card
    assert "New routine" in card
    assert "Move to a workflow" in card, "an admin may move a routine to a workflow"


async def test_pause_and_resume_update_the_row_and_replace_the_card(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    row = await _routine(db_session_factory, owner=AAD_OBJECT_ID, message="my standup")
    async with _running(db_session_factory, teams_api_fake) as service:
        paused_card = await post_activity(service, _click("pause", row))
        paused = await _load(db_session_factory, row)
        resumed_card = await post_activity(service, _click("resume", row))
        resumed = await _load(db_session_factory, row)

    assert paused is not None and not paused.enabled and paused.next_fire_at is None
    assert "Resume" in json.dumps(paused_card), "the replaced card offers the opposite toggle"
    assert resumed is not None and resumed.enabled and resumed.next_fire_at is not None
    assert "Pause" in json.dumps(resumed_card)


@pytest.mark.parametrize("op", ["pause", "output", "delete", "confirm_delete"])
async def test_a_non_owner_is_refused_and_the_row_is_untouched(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake, op: str
) -> None:
    row = await _routine(db_session_factory, owner=AAD_OBJECT_ID, message="my standup")
    async with _running(db_session_factory, teams_api_fake) as service:
        response = await post_activity(service, _click(op, row, user=OTHER_AAD_OBJECT_ID))

    assert response["value"] == NOT_OWNER, "a stale or forwarded card grants nothing"
    assert await _load(db_session_factory, row) == row, "the routine is unchanged"


async def test_an_admin_deletes_any_routine_after_confirming(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    row = await _routine(db_session_factory, owner=OTHER_AAD_OBJECT_ID, message="their digest")
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as service:
        confirm = await post_activity(service, _click("delete", row))
        still_there = await _load(db_session_factory, row)
        done = await post_activity(service, _click("confirm_delete", row))

    assert "can't be undone" in json.dumps(confirm), "delete asks for confirmation first"
    assert still_there is not None, "nothing is deleted before the confirmation"
    assert await _load(db_session_factory, row) is None
    assert "Routine deleted" in json.dumps(done), "the panel returns with a notice"


async def test_create_dialog_is_admin_only(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    fetch = {"data": {"dialog_id": "routine_create", "msteams": {"type": "task/fetch"}}}
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as service:
        admin = await post_activity(service, make_invoke("task/fetch", fetch))
        user = await post_activity(
            service, make_invoke("task/fetch", fetch, user=OTHER_AAD_OBJECT_ID)
        )

    assert admin["task"]["type"] == "continue", "an admin gets the form"
    assert '"daimon"' in json.dumps(admin), "the agent picker lists the tenant's agents"
    assert notice_text(user) == ADMIN_ONLY, "a refusal opens as a one-line dialog"


async def test_create_rejects_a_bad_cron_then_creates_the_routine_for_the_admin(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    form = {"action": "routine_create", "agent": "daimon", "timezone": "UTC", "message": "standup"}
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as service:
        bad = await post_activity(
            service, make_invoke("task/submit", {"data": form | {"cron": "61 * * * *"}})
        )
        good = await post_activity(
            service, make_invoke("task/submit", {"data": form | {"cron": "0 9 * * *"}})
        )

    assert bad["task"]["type"] == "continue", "the form comes back to fix"
    assert "That schedule or time zone isn't valid." in json.dumps(bad)
    assert "Routine created for daimon, every day at 09:00 UTC." in good["task"]["value"]
    async with db_session_factory() as session:
        [row] = await list_routines_for_tenant(session, tenant_id=TENANT)
    assert row.created_by_user_id == AAD_OBJECT_ID, "the clicker owns the routine"
    assert row.next_fire_at is not None
    edits = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    assert edits and edits[-1].url.endswith("/activities/m-7"), "the panel refreshes in place"


async def test_create_and_delete_go_through_the_routine_service(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The panel holds no routine checks of its own: the service's answer is what it shows."""

    async def refuse(*_args: object, **_kwargs: object) -> RoutineRow:
        raise routine_service.RoutineRefused("service said no")

    async def gone(*_args: object, **_kwargs: object) -> None:
        raise routine_service.RoutineNotFound

    monkeypatch.setattr(routine_service, "create_routine", refuse)
    monkeypatch.setattr(routine_service, "delete_routine", gone)
    row = await _routine(db_session_factory, owner=AAD_OBJECT_ID, message="standup")
    form = {
        "action": "routine_create",
        "agent": "daimon",
        "timezone": "UTC",
        "message": "standup",
        "cron": "0 9 * * *",
    }
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as service:
        created = await post_activity(service, make_invoke("task/submit", {"data": form}))
        deleted = await post_activity(service, _click("confirm_delete", row))

    assert "service said no" in json.dumps(created)
    assert deleted["value"] == GONE
    assert await _load(db_session_factory, row) == row, "the service decides what is deleted"


@pytest.mark.parametrize("owner", [AAD_OBJECT_ID, OTHER_AAD_OBJECT_ID])
@pytest.mark.parametrize("failed", [False, True])
async def test_legacy_output_is_owner_only_even_for_admins(
    db_session_factory, teams_api_fake, owner, failed
):
    from daimon.core.stores.routines import record_result

    row = await _routine(db_session_factory, owner=owner, message="legacy")
    async with db_session_factory.begin() as session:
        await record_result(
            session,
            row.id,
            tail="personal-memory-sentinel",
            error="private-error" if failed else None,
        )
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as service:
        response = await post_activity(service, _click("output", row))
    body = json.dumps(response)
    if owner == AAD_OBJECT_ID:
        assert ("private-error" if failed else "personal-memory-sentinel") in body
    else:
        assert "Only the owner" in body
        assert "private-error" not in body and "personal-memory-sentinel" not in body


async def test_resume_of_running_routine_is_a_plain_reply(db_session_factory, teams_api_fake):
    row = await _routine(db_session_factory, owner=AAD_OBJECT_ID, message="my standup")
    async with _running(db_session_factory, teams_api_fake) as service:
        response = await post_activity(service, _click("resume", row))
    assert response["value"] == "This routine is already on."
    assert await _load(db_session_factory, row) == row


async def test_a_move_answers_at_once_runs_once_and_edits_the_panel_with_the_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Moving checks publish rules, which outlast Teams' five-second invoke window, past
    which Teams presses again: the press answers at once, a second press while it runs
    starts nothing, and the panel ends with the outcome."""
    actor = Actor(user_id="u1", tenant_id=uuid.uuid4(), is_admin=True, conversation_id="19:c")
    monkeypatch.setattr(routines_panel, "card_actor", AsyncMock(return_value=actor))
    release = asyncio.Event()

    async def moving(*_: object, **__: object) -> str:
        await release.wait()
        return "Fix 2 problems first."

    move = AsyncMock(side_effect=moving)
    monkeypatch.setattr(routines_panel, "move_routine", move)
    shown = AsyncMock(side_effect=lambda *_, notice, **__: notice_adaptive_card(f"Panel: {notice}"))
    monkeypatch.setattr(RoutinesPanel, "_panel", shown)
    sender = AsyncMock()
    tasks: list[asyncio.Task[None]] = []

    def spawn(coro: Coroutine[Any, Any, None], *, name: str) -> asyncio.Task[None]:
        tasks.append(asyncio.create_task(coro, name=name))
        return tasks[-1]

    runtime = SimpleNamespace(sessionmaker=None, settings=None, anthropic=None)
    panel = RoutinesPanel(cast("Any", runtime), sender=sender, spawn=spawn)
    data = {"action": "routines", "op": "move", "routine": str(uuid.uuid4())}
    activity = SimpleNamespace(
        value=SimpleNamespace(action=SimpleNamespace(data=data)),
        reply_to_id="card-1",
        conversation=SimpleNamespace(id="19:c"),
    )
    ctx = cast("Any", SimpleNamespace(activity=activity))
    answers = [await panel.on_action(ctx) for _ in range(2)]
    assert all(routines_panel.MOVING in a.model_dump_json() for a in answers), answers
    release.set()
    await asyncio.gather(*tasks)
    assert move.await_count == 1, "a press while moving starts no second move"
    [(conversation, update), kwargs] = sender.send.await_args
    assert (conversation, update.id, kwargs) == ("19:c", "card-1", {"service_url": SERVICE_URL})
    assert "Fix 2 problems first." in update.model_dump_json()
