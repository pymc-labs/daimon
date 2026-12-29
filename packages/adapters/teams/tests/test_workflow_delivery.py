"""Teams posts a workflow's Finish result and owner notice through the shared poller."""

from __future__ import annotations

import re
import time
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from daimon.adapters.teams.direct_chats import BotNotInTeam, SdkDirectChats
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.lifecycle import TeamsSender
from daimon.adapters.teams.workflow_delivery import make_teams_workflow_poster
from daimon.core import routine_delivery
from daimon.core._models import WorkflowRunEvent
from daimon.core.config import AgentIdentitySettings
from daimon.core.delivery import FILES_FAILED, DeliveryOutcome, JobPoster, poll_once
from daimon.core.output_delivery import DeliverableFile
from daimon.core.stores import accounts, tenants, workflow_deliveries
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.file_uploads import WORKFLOW_OUTPUT_PREFIX, stage_upload
from daimon.core.stores.teams_channel_subscriptions import insert_teams_channel_subscription
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.web_links import TenantLinks, WebLinks
from daimon.core.workflows import runs
from daimon.core.workflows.post_step import PostStepExecutor
from daimon.testing.factories import make_platform_principal
from daimon.testing.platform_surface import PlatformMessageCapture, SurfaceRecorder
from daimon.testing.teams_surface import OfflineTeamsSender
from daimon.testing.teams_surface import _decode as decode  # pyright: ignore[reportPrivateUsage]
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

HOME = "19:home@thread.tacv2"


class RosterChats(SdkDirectChats):
    """The real posting code over the offline sender; the speaker is on the roster. Posts in
    a thread are kept in `replies`, as the offline sender takes one conversation."""

    replies: ClassVar[list[tuple[str, str]]] = []

    async def post(self, conversation_id: str, text: str) -> str:
        if ";messageid=" not in conversation_id:
            return await super().post(conversation_id, text)
        self.replies.append((conversation_id, text))
        return f"reply-{len(self.replies)}"

    async def member(
        self, conversation_id: str, aad_object_id: str, *, strict: bool = False
    ) -> str | None:
        return "29:speaker" if aad_object_id == "aad-1" else None


class SentFiles:
    """`TeamsOutputDelivery` as the poster sees it: keeps what it was given, says if it went."""

    def __init__(self, *, goes: bool = True, raises: Exception | None = None) -> None:
        self.goes = goes
        self.raises = raises
        self.given: list[tuple[TeamsInbound, DeliverableFile]] = []

    async def deliver_provider_output(
        self, inbound: TeamsInbound, session_id: str, file: DeliverableFile
    ) -> bool:
        self.given.append((inbound, file))
        if self.raises is not None:
            raise self.raises
        return self.goes


async def _world(db_session: AsyncSession, nodes: dict[str, Any]) -> World:
    world = await make_world(db_session, nodes, next(iter(nodes)), platform="teams", home=HOME)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="teams", external_id="aad-1", tenant=tenant, account=owner
    )
    await db_session.commit()
    return world


async def _deliver(
    world: World,
    client: object | None = None,
    files: SentFiles | None = None,
    outcomes: list[DeliveryOutcome] | None = None,
    web: WebLinks | None = None,
) -> tuple[PlatformMessageCapture, ...]:
    recorder = SurfaceRecorder(
        evidence_id="wf", destination_id=HOME, thread_id=None, clock=time.monotonic, decode=decode
    )
    sender = OfflineTeamsSender(recorder, service_url=SERVICE_URL)
    chats = RosterChats(MagicMock(), cast(TeamsSender, sender), entra_tenant_id="entra")

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def links(*_: object) -> TenantLinks | None:
        return web and web.for_tenant(world.tenant_id, admin=False)

    poster = make_teams_workflow_poster(
        world.sm, chats, tenant_id=world.tenant_id, settings=world.settings, links=links,
        outputs=files or SentFiles(), client=client,  # type: ignore[arg-type]
    )  # fmt: skip

    async def recording(row: DeliveryRow) -> DeliveryOutcome:
        outcome = await poster(row)
        if outcomes is not None:
            outcomes.append(outcome)
        return outcome

    assert await poll_once(
        world.sm, platform="teams", post=JobPoster(no_routine, recording), now=NOW
    )
    return recorder.surviving_messages()


async def _delivered(db_session: AsyncSession, nodes: dict[str, Any]) -> PlatformMessageCapture:
    world = await _world(db_session, nodes)
    await world.run()
    [message] = await _deliver(world)
    return message


async def test_a_finish_posts_to_home_naming_the_workflow(db_session: AsyncSession) -> None:
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "All done"}}}
    message = await _delivered(db_session, nodes)
    assert message.body_texts == ('All done\nfrom the workflow "T"',), message


async def _with_files(db_session: AsyncSession) -> World:
    """A Finish whose message carries a file that is stored and one that is gone."""
    deliver = {"to": "home", "message": "Report", "files": "${{ steps.a.files }}"}
    nodes = {"a": {"kind": "agent", "instructions": "Make it", "next": "f"}}
    world = await _world(db_session, nodes | {"f": {"kind": "finish", "deliver": deliver}})
    async with world.sm.begin() as s:
        handle = await stage_upload(
            s,
            tenant_id=world.tenant_id,
            title=f"{WORKFLOW_OUTPUT_PREFIX}run",
            display_filename="report.csv",
            content_type="text/csv",
            content=b"a,b\n",
            now=NOW,
        )
    csv = {"mime_type": "text/csv", "staged": True}
    files = [
        {"file_id": handle, "filename": "report.csv", "size_bytes": 4} | csv,
        {"file_id": "gone", "filename": "gone.csv", "size_bytes": 4} | csv,
    ]
    await world.run_with_files(files)
    return world


async def test_a_posts_file_goes_the_way_a_sessions_output_files_do_and_a_gone_one_is_a_line(
    db_session: AsyncSession,
) -> None:
    world, sent = await _with_files(db_session), SentFiles()
    [message, note] = await _deliver(world, files=sent)
    assert message.body_texts == ('Report\nfrom the workflow "T"',), "the words carry no file line"
    [(inbound, file)] = sent.given
    assert (file.filename, file.content) == ("report.csv", b"a,b\n"), "the stored file is sent"
    assert (inbound.kind, inbound.channel_id, inbound.conversation_id, inbound.team_id) == (
        "channel",
        HOME,
        HOME,
        HOME,
    ), "General's id is its team's"
    assert inbound.service_url is None, "unknown until the consent click names its host"
    assert note.body_texts == ("`gone.csv` could not be sent. Ask the workflow's owner for it.",)


async def test_a_posts_file_offer_carries_the_channels_recorded_service_url(
    db_session: AsyncSession,
) -> None:
    """A regional tenant's consent click arrives on its own host, so the offer must carry it."""
    world, sent = await _with_files(db_session), SentFiles()
    regional = "https://smba.trafficmanager.net/emea/"
    async with world.sm.begin() as session:
        await insert_teams_channel_subscription(
            session, tenant_id=world.tenant_id, channel_id=HOME, team_id="t", group_id="g",
            channel_type="private", channel_name=None, team_name=None, bot_name=None,
            service_url=regional, subscription_id="s", client_state_sha256=b"x",
            expires_at=NOW + timedelta(days=1),
        )  # fmt: skip
    await _deliver(world, files=sent)
    [(inbound, _)] = sent.given
    assert inbound.service_url == regional, "the recorded host, not the global default"


async def test_a_file_error_after_the_message_leaves_the_post_sent_with_a_note(
    db_session: AsyncSession,
) -> None:
    """An error that is not Teams' own (here a lost-destination refusal) must not relabel a
    post whose message is already out."""
    world = await _with_files(db_session)
    seen: list[DeliveryOutcome] = []
    [message] = await _deliver(
        world, files=SentFiles(raises=RuntimeError("changed")), outcomes=seen
    )
    assert message.body_texts == ('Report\nfrom the workflow "T"',), message
    [outcome] = seen
    assert (outcome.status, outcome.note) == ("delivered", FILES_FAILED), "delivered, with a note"
    assert outcome.placed is not None, "where the message went is kept"


async def test_a_file_teams_cannot_take_is_a_line_and_the_post_still_counts_as_delivered(
    db_session: AsyncSession,
) -> None:
    world = await _with_files(db_session)
    [message, *notes] = await _deliver(world, files=SentFiles(goes=False))
    assert message.body_texts == ('Report\nfrom the workflow "T"',), message
    assert [n.body_texts for n in notes] == [
        ("`report.csv` could not be sent. Ask the workflow's owner for it.",),
        ("`gone.csv` could not be sent. Ask the workflow's owner for it.",),
    ], notes


async def test_a_failed_run_sends_the_owner_an_error_card(db_session: AsyncSession) -> None:
    world = await _world(db_session, {"f": {"kind": "finish", "outcome": "failed"}})
    await world.share()
    await world.run()
    web = WebLinks("https://daimon.example", frozenset({"workflows"}))
    [message] = await _deliver(world, web=web)
    text = " ".join(message.card_texts)
    assert re.search(
        r"T failed\n\nRun: 1\n\nFailed: [^\n]+ UTC\n\nStep: F\n\n"
        r"Cause: The workflow ends as failed at this step\.",
        text,
    ), message
    assert "Open run" in str(message) and "/runs/1" in str(message), "the run is one press away"


async def test_a_titled_post_goes_in_one_title_thread_and_says_where(
    db_session: AsyncSession,
) -> None:
    deliver = {"to": "home", "thread": "Weekly", "message": "Run ${{ run.number }}"}
    world = await _world(db_session, {"f": {"kind": "finish", "deliver": deliver}})
    RosterChats.replies.clear()
    run = await world.run()
    [title] = await _deliver(world)
    await world.run()
    assert await _deliver(world) == (), "the second run makes no title post"
    thread = f"{HOME};messageid={title.message_id}"
    assert title.body_texts[0] == "Weekly", title
    assert [(c, t.split("\n")[0]) for c, t in RosterChats.replies] == [
        (thread, "Run 1"),
        (thread, "Run 2"),
    ], "both runs post in the one title thread"
    async with world.sm() as s:
        assert await workflow_deliveries.opened_threads(s, run.id) == {thread}, (
            "the post says which thread it went to"
        )


async def test_a_post_as_an_agent_carries_its_name_where_identity_is_on(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Teams has no per-message face: the agent's name heads the post, as in chat replies."""
    monkeypatch.setattr(
        routine_delivery, "find_agent_by_daimon_tag",
        AsyncMock(return_value=SimpleNamespace(id="agent_d", metadata={})),
    )  # fmt: skip
    monkeypatch.setattr(routine_delivery, "agent_display_name", AsyncMock(return_value="Deal Desk"))
    nodes = {
        "p": {"kind": "post", "to": "home", "message": "Hi", "as_agent": "deal-desk", "next": "f"},
        "f": {"kind": "finish"},
    }
    texts: list[str] = []
    for on in (True, False):
        world = await _world(db_session, nodes)
        world.settings = world.settings.model_copy(
            update={"agent_identity": AgentIdentitySettings(enabled=on)}
        )
        claimed = await world.claim((await world.run()).id, "p")
        posts = {"post": PostStepExecutor(world.sm)}
        await runs.execute(world.sm, world.settings, posts, claimed, clock=lambda: NOW)
        [message] = await _deliver(world, SimpleNamespace())
        texts.append(message.body_texts[0])
    assert texts[0].startswith("**Deal Desk**\n\nHi"), texts
    assert texts[1].startswith("Hi"), "identity off: as Daimon"


async def test_a_bot_the_team_does_not_have_and_a_message_it_will_not_take_say_so(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "Hi"}}}

    async def refused(*_: object, **__: object) -> str | None:
        raise BotNotInTeam

    outcomes: list[DeliveryOutcome] = []
    world = await _world(db_session, nodes)
    await world.run()
    monkeypatch.setattr(RosterChats, "member", refused)
    assert await _deliver(world, outcomes=outcomes) == ()
    assert [o.note for o in outcomes] == ["bot_not_in_team", "recipient_not_on_platform"]
    assert await world.delivery_notes("notice") == ["recipient_not_on_platform"]

    async def rejected(*_: object, **__: object) -> str:
        request = httpx.Request("POST", "https://teams.example/v3")
        raise httpx.HTTPStatusError(
            "bad", request=request, response=httpx.Response(400, request=request)
        )

    outcomes.clear()
    world = await _world(db_session, nodes)
    await world.run()
    monkeypatch.undo()
    monkeypatch.setattr(RosterChats, "post", rejected)
    assert await _deliver(world, outcomes=outcomes) == ()
    assert [o.note for o in outcomes] == ["post_failed", "recipient_not_on_platform"]
    assert await world.delivery_notes("notice") == ["recipient_not_on_platform"]


async def _with_big_file(db_session: AsyncSession) -> World:
    """A Finish whose message names one file Teams does not take."""
    deliver = {"to": "home", "message": "Report", "files": "${{ steps.a.files }}"}
    nodes = {"a": {"kind": "agent", "instructions": "Make it", "next": "f"}}
    world = await _world(db_session, nodes | {"f": {"kind": "finish", "deliver": deliver}})
    big = {"file_id": "f2", "filename": "big.zip", "mime_type": "application/zip"}
    await world.run_with_files([big | {"size_bytes": 150 * 2**20}])
    return world


async def test_a_file_cut_for_size_is_a_warning_on_the_run(db_session: AsyncSession) -> None:
    world = await _with_big_file(db_session)
    [message] = await _deliver(world)
    assert "can't be attached here" in message.body_texts[0], "the post says so"
    warned = (
        await db_session.scalars(
            select(WorkflowRunEvent).where(WorkflowRunEvent.type == "step.warning")
        )
    ).all()
    assert [e.data for e in warned] == [
        {
            "warning": "post_cut",
            "message": "`big.zip` (150 MB) was too large to attach, so the post went without it.",
        }
    ], "the run's ledger says the post went without the file"
