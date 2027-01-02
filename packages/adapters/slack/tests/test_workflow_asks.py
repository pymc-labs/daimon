"""Workflow asks on Slack: posted with buttons, answered in the thread under them, then closed."""

from __future__ import annotations

import time
import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import aiohttp
import pytest
from daimon.adapters.slack import workflow_asks, workflow_delivery
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.delivery import DeliveryOutcome, JobPoster, poll_once
from daimon.core.stores import accounts, tenants, workflow_waits
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import RoutineRow
from daimon.core.workflows import asks, inbox
from daimon.core.workflows.access import Who
from daimon.core.workflows.service import Env
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.platform_surface import SurfaceRecorder
from daimon.testing.slack_surface import OfflineSlackClient
from daimon.testing.slack_surface import _decode as decode  # pyright: ignore[reportPrivateUsage]
from daimon.testing.workflows import NOW, World, make_world
from slack_sdk.web.async_slack_response import AsyncSlackResponse
from sqlalchemy.ext.asyncio import AsyncSession

HOME = "C0HOME"


class AskClient(OfflineSlackClient):
    """The offline surface; the DM opens on the home channel and thread replies are kept."""

    def __init__(self, recorder: SurfaceRecorder) -> None:
        super().__init__(recorder)
        self.replies: list[dict[str, Any]] = []
        self.deleted: list[str] = []
        self.whispers: list[dict[str, Any]] = []
        self.offline = False

    async def api_call(self, api_method: str, **kwargs: Any) -> AsyncSlackResponse:
        if self.offline:
            raise aiohttp.ClientConnectionError("no route to Slack")
        body = cast("dict[str, Any]", kwargs.get("json") or kwargs.get("data") or {})
        reads: dict[str, dict[str, Any]] = {
            "conversations.info": {"channel": {"id": HOME, "is_member": True}},
            "conversations.open": {"channel": {"id": HOME}},
            "users.info": {"user": {"id": "U1"}},
            "chat.getPermalink": {"permalink": "https://example.slack.com/archives/C1/p1"},
        }
        if api_method == "chat.postMessage" and body.get("thread_ts"):
            self.replies.append(body)
            reads[api_method] = {"ts": "9.9"}
        if api_method == "chat.delete":
            self.deleted.append(kwargs["params"]["ts"])
            reads[api_method] = {}
        if api_method == "chat.postEphemeral":
            self.whispers.append(body)
            reads[api_method] = {}
        if api_method not in reads:
            return await super().api_call(api_method, **kwargs)
        return AsyncSlackResponse(
            client=self,
            http_verb="POST",
            api_url="",
            req_args={},
            data={"ok": True} | reads[api_method],
            headers={},
            status_code=200,
        )


async def _world(db_session: AsyncSession, ask: dict[str, Any]) -> tuple[World, Any]:
    nodes = {
        "ok": {"kind": "approval", "next": "f", **ask},
        "f": {"kind": "finish", "output": "${{ steps.ok.output }}"},
    }
    world = await make_world(db_session, nodes, "ok", platform="slack", home=HOME)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    teammate = await make_account(db_session, tenant=tenant)
    for user, account in (("U1", owner), ("U2", teammate)):
        await make_platform_principal(
            db_session, platform="slack", external_id=user, tenant=tenant, account=account
        )
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    await db_session.commit()
    return world, teammate.id


def _surface(world: World, monkeypatch: pytest.MonkeyPatch) -> tuple[AskClient, SlackRuntime]:
    recorder = SurfaceRecorder(
        evidence_id="wf", destination_id=HOME, thread_id=None, clock=time.monotonic, decode=decode
    )
    client = AskClient(recorder)

    async def resolve(runtime: object, *, team_id: str) -> object:
        return client

    monkeypatch.setattr(workflow_delivery, "resolve_web_client", resolve)
    monkeypatch.setattr(workflow_asks, "resolve_web_client", resolve)
    runtime = SimpleNamespace(
        sessionmaker=world.sm,
        settings=world.settings,
        anthropic=MagicMock(),
        deployment_default=MagicMock(),
        resolver_cache=MagicMock(),
    )
    return client, cast(SlackRuntime, runtime)


async def _deliver(world: World, runtime: SlackRuntime) -> None:
    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    poster = JobPoster(no_routine, workflow_delivery.make_slack_workflow_poster(runtime))
    while await poll_once(world.sm, platform="slack", post=poster, now=NOW):
        pass


async def _press(world: World, wait_id: uuid.UUID, user: str) -> dict[str, Any]:
    """What Slack sends for a press of Approve on the posted question."""
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
        tenant = await tenants.get_tenant(s, world.tenant_id)
    assert tenant is not None
    return {
        "actions": [{"action_id": f"wfa:{wait_id}:approve"}],
        "container": {"message_ts": post.message_id},
        "team": {"id": tenant.external_id},
        "channel": {"id": HOME},
        "user": {"id": user},
    }


async def _claims(runtime: SlackRuntime, world: World, user: str, text: str, ts: str) -> bool:
    async with world.sm() as s:
        tenant = await tenants.get_tenant(s, world.tenant_id)
    assert tenant is not None
    event = {"type": "message", "channel": HOME, "user": user, "text": text, "ts": "5.5"}
    if ts:
        event["thread_ts"] = ts
    return await workflow_asks.claim_event(runtime, event, team_id=tenant.external_id)


async def test_ask_a_teammate_by_dm_resolves_in_the_thread_under_it(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, teammate = await _world(db_session, {"approvers": ["${{ inputs.who }}"]})
    client, runtime = _surface(world, monkeypatch)
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, runtime)
    [ask] = client.recorder.surviving_messages()
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
    assert (post.thread_id, post.addressee_account_id) == (f"{HOME}:{post.message_id}", teammate)
    assert "Approve" in str(ask), ask
    env = Env(world.sm, world.settings, Who(world.tenant_id, teammate), NOW)
    [sent] = (await inbox.item(env, wait_id)).sent
    assert (sent["platform"], sent["where"][:18]) == ("slack", "Direct message to "), sent
    assert sent["link"] == "https://example.slack.com/archives/C1/p1", "the run links the ask"

    assert not await _claims(runtime, world, "U2", "approve", ""), "no thread, no answer"
    assert await _claims(runtime, world, "U2", "approve", post.message_id)
    assert (await world.get(run.id)).status == "succeeded"
    answer = (await inbox.item(env, wait_id)).answer
    assert answer is not None and answer["via"] == "slack", answer
    [closed] = client.recorder.surviving_messages()
    assert "Approved.\\n" in str(closed.body_texts), "the question changes at once"
    assert "actions" not in str(closed), closed
    await _deliver(world, runtime)
    [queued] = client.recorder.surviving_messages()
    assert queued.body_texts == closed.body_texts, "the queued update writes the same words"


async def test_a_press_shows_its_answer_on_the_question_and_its_reminder_goes(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, teammate = await _world(db_session, {"approvers": ["${{ inputs.who }}"]})
    client, runtime = _surface(world, monkeypatch)
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, runtime)
    async with world.sm.begin() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
        assert wait is not None
        await asks.queue_reminders(s, wait)
    await _deliver(world, runtime)
    assert "still waiting" in str(client.replies), client.replies

    await workflow_asks.handle_ask_action(runtime, await _press(world, wait_id, "U9"))
    [refused] = client.whispers
    assert "Ask " in str(refused), "only the presser reads why not"
    await workflow_asks.handle_ask_action(runtime, await _press(world, wait_id, "U2"))
    [closed] = client.recorder.surviving_messages()
    assert "Approved.\\n" in str(closed.body_texts) and "actions" not in str(closed), closed
    assert len(client.whispers) == 1, "nothing beside the question"
    await _deliver(world, runtime)
    assert client.deleted == ["9.9"], "a settled question needs no reminder"


async def test_an_answer_slack_cannot_show_at_once_shows_with_its_queued_update(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, teammate = await _world(db_session, {"approvers": ["${{ inputs.who }}"]})
    client, runtime = _surface(world, monkeypatch)
    run = await world.run(inputs={"who": str(teammate)})
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, runtime)

    client.offline = True
    await workflow_asks.handle_ask_action(runtime, await _press(world, wait_id, "U2"))
    assert (await world.get(run.id)).status == "succeeded"
    client.offline = False
    await _deliver(world, runtime)
    [closed] = client.recorder.surviving_messages()
    assert "Approved.\\n" in str(closed.body_texts), closed


async def test_ask_reviewer_in_a_thread_refuses_strangers(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, _ = await _world(
        db_session, {"approvers": ["thread"], "deliver": "thread", "answer": "text"}
    )
    client, runtime = _surface(world, monkeypatch)
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    await _deliver(world, runtime)
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
    assert post.addressee_account_id is None, post

    assert not await _claims(runtime, world, "U2", "lunch?", "1.1"), "other threads are chat"
    assert await _claims(runtime, world, "U9", "ship it", post.message_id)
    assert "Ask " in str(client.replies[-1]), client.replies
    assert await _claims(runtime, world, "U2", "Ship it", post.message_id)
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict) and output["text"] == "Ship it", output
    said = len(client.replies)
    assert await _claims(runtime, world, "U2", "Ship it", post.message_id), "delivered again"
    assert len(client.replies) == said, "it is done with, and nothing is said"
