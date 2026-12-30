"""Discord posts a workflow's Finish result and owner notice through the shared poller."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from types import SimpleNamespace
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord import workflow_delivery
from daimon.core import routine_delivery
from daimon.core.agent_identity import AgentIdentity
from daimon.core.config import AgentIdentitySettings
from daimon.core.delivery import DeliveryOutcome, JobPoster, note_words, poll_once
from daimon.core.discord_card import component_text
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.stores import accounts, tenants, workflow_waits
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.file_uploads import WORKFLOW_OUTPUT_PREFIX, stage_upload
from daimon.core.web_links import TenantLinks, WebLinks
from daimon.core.workflows import runs
from daimon.core.workflows.post_step import PostStepExecutor
from daimon.testing.discord_surface import DiscordMessageCapture, DiscordSurfaceHarness
from daimon.testing.factories import make_platform_principal
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def _delivered(
    db_session: AsyncSession,
    nodes: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    identity: bool | None = None,
    inputs: Callable[[World], Awaitable[dict[str, Any]]] | None = None,
    worlds: list[World] | None = None,
) -> DiscordMessageCapture:
    """The one post the run sent; with `identity`, its Post step `p` posts first, with agent
    identity on or off. `inputs` gives the run's files once the world exists."""
    [message] = await _all_delivered(db_session, nodes, monkeypatch, identity, inputs, worlds)
    return message


async def _all_delivered(
    db_session: AsyncSession,
    nodes: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    identity: bool | None = None,
    inputs: Callable[[World], Awaitable[dict[str, Any]]] | None = None,
    worlds: list[World] | None = None,
    creator_post_access: bool | None = True,
    guild_membership: bool | None = True,
    dm_open: bool = False,
    links: WebLinks | None = None,
) -> tuple[DiscordMessageCapture, ...]:
    """Every message the run sent, as `_delivered` runs it; `worlds` collects the world."""
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    thread = harness.thread
    world = await make_world(
        db_session,
        nodes,
        next(iter(nodes)),
        home=str(thread.id),
        workspace_id=str(thread.guild.id),
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="103", tenant=tenant, account=owner
    )
    await db_session.commit()
    if worlds is not None:
        worlds.append(world)
    given = {} if inputs is None else await inputs(world)
    # Files only attach where an earlier step made them: agent step `a` does.
    run = await (world.run_with_files(given["files"]) if given else world.run())
    if identity is not None:
        world.settings = world.settings.model_copy(
            update={"agent_identity": AgentIdentitySettings(enabled=identity)}
        )
        posts = {"post": PostStepExecutor(world.sm)}
        claimed = await world.claim(run.id, "p")
        await runs.execute(world.sm, world.settings, posts, claimed, clock=lambda: NOW)

    async def fetch(channel_id: int) -> object:
        assert channel_id == thread.id, "only the home thread is fetched"
        return thread

    async def may_post(channel: object, source: object, user_id: int) -> bool | None:
        return creator_post_access if user_id == 103 else False

    async def membership(tenant_id: object, guild_id: object, user_id: object) -> Membership:
        return Membership(is_member=guild_membership)

    async def open_dm(guild_id: int, user_id: int) -> discord.abc.Messageable:
        if dm_open:
            return thread
        response = SimpleNamespace(status=403, reason="Forbidden")
        raise discord.Forbidden(
            cast("Any", response), {"code": 50007, "message": "Cannot send messages to this user"}
        )

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def links_at(*_: object) -> TenantLinks | None:
        return links and links.for_tenant(world.tenant_id, admin=False)

    monkeypatch.setattr(workflow_delivery, "creator_may_post", may_post)
    poster = workflow_delivery.make_discord_workflow_poster(
        world.sm,
        settings=world.settings,
        links=links_at,
        fetch_channel=fetch,
        open_dm=open_dm,
        membership_resolver=CachedMembershipResolver(membership),
        output_client=cast("Any", SimpleNamespace()),
        client=harness.client,
    )
    assert await poll_once(
        world.sm, platform="discord", post=JobPoster(no_routine, poster), now=NOW
    )
    return harness.gateway.surviving_messages()


async def test_a_finish_posts_to_home_pinging_only_who_it_tags(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    message = "Done [report](/workspace/outputs/report.txt) @everyone, <@104>"
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": message}}}
    posted = await _delivered(db_session, nodes, monkeypatch)
    assert posted.content == 'Done report @\u200beveryone, <@104>\n-# from the workflow "T"', posted
    pings = json.loads(posted.payload_json)["allowed_mentions"]
    assert (pings["users"], pings["parse"]) == ([104], []), "only the tagged person is pinged"


async def test_a_result_carries_its_files_and_names_one_too_big_for_discord(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def files(world: World) -> dict[str, Any]:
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
        small = {"file_id": handle, "filename": "report.csv", "mime_type": "text/csv"}
        big = {"file_id": "f2", "filename": "big.zip", "mime_type": "application/zip"}
        gone = {"file_id": "f3", "filename": "gone.csv", "mime_type": "text/csv", "staged": True}
        return {
            "files": [
                small | {"size_bytes": 4, "staged": True},
                big | {"size_bytes": 150 * 2**20},
                gone | {"size_bytes": 4},
            ]
        }

    deliver = {"to": "home", "message": "## Report", "files": "${{ steps.a.files }}"}
    nodes = {"a": {"kind": "agent", "instructions": "Make it", "next": "f"}} | {
        "f": {"kind": "finish", "deliver": deliver}
    }
    worlds: list[World] = []
    posted = await _delivered(db_session, nodes, monkeypatch, inputs=files, worlds=worlds)
    assert posted.attachment_names == ("report.csv",), "the file that fits is on the message"
    assert posted.content == (
        "## Report\n\n`big.zip` (150 MB) can't be attached here. Ask the workflow's owner for it."
        "\n\n`gone.csv` could not be sent. Ask the workflow's owner for it.\n"
        '-# from the workflow "T"'
    ), posted
    assert await worlds[0].warnings() == [
        {
            "warning": "post_cut",
            "message": "`big.zip` (150 MB) was too large to attach, so the post went without it.",
        }
    ], "the run's ledger says the post went without the file"


async def test_a_file_that_changed_or_is_gone_is_a_line_and_the_post_still_goes(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One whose size no longer matches, a gone one on the message and a gone one posted after
    it (the files together overflow the upload limit) each become the could-not-be-sent line."""

    async def files(world: World) -> dict[str, Any]:
        async with world.sm.begin() as s:
            handle = await stage_upload(
                s,
                tenant_id=world.tenant_id,
                title=f"{WORKFLOW_OUTPUT_PREFIX}run",
                display_filename="changed.csv",
                content_type="text/csv",
                content=b"a,b\n",
                now=NOW,
            )
        csv = {"mime_type": "text/csv", "staged": True}
        gone = {"file_id": "gone"} | csv
        return {
            "files": [
                {"file_id": handle, "filename": "changed.csv", "size_bytes": 5} | csv,
                {"filename": "gone1.csv", "size_bytes": 6 * 2**20} | gone,
                {"filename": "gone2.csv", "size_bytes": 6 * 2**20} | gone,
            ]
        }

    deliver = {"to": "home", "message": "## Report", "files": "${{ steps.a.files }}"}
    nodes = {"a": {"kind": "agent", "instructions": "Make it", "next": "f"}} | {
        "f": {"kind": "finish", "deliver": deliver}
    }
    posted, after = await _all_delivered(db_session, nodes, monkeypatch, inputs=files)
    assert posted.attachment_names == (), "no file is left to attach"
    assert posted.content == (
        "## Report\n\n`changed.csv` could not be sent. Ask the workflow's owner for it."
        "\n\n`gone1.csv` could not be sent. Ask the workflow's owner for it.\n"
        '-# from the workflow "T"'
    ), posted
    assert after.content == "`gone2.csv` could not be sent. Ask the workflow's owner for it.", after


async def test_a_failed_run_sends_the_owner_a_notice_card(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def shared(world: World) -> dict[str, Any]:
        await world.share()
        return {}

    nodes = {"f": {"kind": "finish", "outcome": "failed"}}
    web = WebLinks("https://daimon.example", frozenset({"workflows"}))
    [posted] = await _all_delivered(db_session, nodes, monkeypatch, links=web, inputs=shared)
    payload = json.loads(posted.payload_json)
    assert not payload.get("embeds"), "a notice is a card, not an embed"
    (text,) = component_text(payload["components"])
    assert posted.embed_texts == (text,), posted
    assert re.fullmatch(
        r"### T failed\nRun: 1\nFailed: <t:\d+:f>\nStep: F\n"
        r"Cause: The workflow ends as failed at this step\.",
        text,
    ), "one fact a line, and a channel is in its own server already"
    assert posted.component_labels == ("Open run",), "the run is one press away"
    assert "https://daimon.example" in posted.payload_json, posted


async def test_a_notice_in_a_direct_message_names_the_server(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "Hi"}}}
    [posted] = await _all_delivered(
        db_session, nodes, monkeypatch, creator_post_access=False, dm_open=True
    )
    (text,) = component_text(json.loads(posted.payload_json)["components"])
    assert text.startswith("### T: result not posted\nServer: offline QA\nRun: 1\nTried: <t:"), text
    assert "\nCause: " in text and posted.component_labels == (), "no page, no button"


async def test_a_titled_post_finds_its_thread_active_or_archived(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def thread(id_: int, name: str, parent: int = 1, private: bool = False) -> SimpleNamespace:
        return SimpleNamespace(id=id_, name=name, parent_id=parent, is_private=lambda: private)

    active = [
        thread(5, "Week", parent=2),
        thread(6, "Week 7"),
        thread(4, "Week", private=True),
        thread(10, "Secret", private=True),
        thread(7, "Week"),
    ]
    archived = [thread(8, "Old"), thread(9, "Week 8")]

    async def active_threads() -> list[SimpleNamespace]:
        return active

    async def archived_threads(limit: int | None) -> AsyncIterator[SimpleNamespace]:
        for t in archived:
            yield t

    channel = SimpleNamespace(
        id=1,
        guild=SimpleNamespace(active_threads=active_threads),
        archived_threads=archived_threads,
    )
    find = workflow_delivery.find_thread
    as_channel = cast("discord.TextChannel", channel)
    assert await find(as_channel, "Week") == "7", "an active thread under this channel only"
    assert await find(as_channel, "Week 8") == "9", "then the archived ones"
    assert await find(as_channel, "week 8") is None, "the name must match exactly"
    assert await find(as_channel, "Secret") is None, "a private thread is never adopted"


class _Face:
    """Records the name and face a post goes out under, then sends it as the channel."""

    made: ClassVar[list[tuple[str, str | None]]] = []

    def __init__(
        self, _client: object, channel: Any, *, name: str, avatar_url: str | None, **_kw: object
    ) -> None:
        self.channel = channel
        _Face.made.append((name, avatar_url))

    async def send(self, **kw: Any) -> Any:
        return await self.channel.send(**kw)


@pytest.mark.parametrize("on", [True, False], ids=["identity-on", "identity-off"])
async def test_a_post_as_an_agent_goes_out_under_its_name_and_face_where_identity_is_on(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, on: bool
) -> None:
    face = AgentIdentity(name="Deal Desk", avatar_url="https://faces.example/d.png", builtin=False)
    agent = SimpleNamespace(id="agent_d", metadata={})
    monkeypatch.setattr(routine_delivery, "find_agent_by_daimon_tag", AsyncMock(return_value=agent))
    monkeypatch.setattr(routine_delivery, "agent_display_name", AsyncMock(return_value="Deal Desk"))
    monkeypatch.setattr(routine_delivery, "resolve_agent_identity", AsyncMock(return_value=face))
    monkeypatch.setattr(workflow_delivery, "DiscordPostTransport", _Face)
    nodes = {
        "p": {"kind": "post", "to": "home", "message": "Hi", "as_agent": "deal-desk", "next": "f"},
        "f": {"kind": "finish"},
    }
    _Face.made.clear()
    posted = await _delivered(db_session, nodes, monkeypatch, identity=on)
    assert posted.content.startswith("Hi"), posted
    assert _Face.made == ([("Deal Desk", face.avatar_url)] if on else []), on


async def test_an_ask_update_edits_the_card_in_the_channel_its_thread_opened_from(
    db_session: AsyncSession,
) -> None:
    """An `open_thread` ask's card sits in the channel; its thread is made from the card, so
    the card is never found inside the thread."""
    from daimon.core.stores import workflow_deliveries

    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", home="111")
    run = await world.run()
    await workflow_deliveries.queue_delivery(
        db_session,
        tenant_id=world.tenant_id,
        workflow_id=world.workflow_id,
        run_id=run.id,
        kind="ask_update",
        target={"kind": "edit", "channel_id": "111", "thread_id": "222", "message_id": "222"},
        payload={"text": "Approved", "files": [], "workflow": "T", "update": True},
    )
    await db_session.commit()
    fetched: list[int] = []
    edited: list[str] = []

    async def edit(**kw: Any) -> None:
        edited.append(kw["content"])

    class Channel(discord.abc.Messageable):
        def get_partial_message(self, _id: int) -> SimpleNamespace:
            return SimpleNamespace(edit=edit)

        async def _get_channel(self) -> Any:
            raise AssertionError("nothing is sent")

    async def fetch(channel_id: int) -> object:
        fetched.append(channel_id)
        return Channel()

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def no_links(*_: object) -> None:
        return None

    poster = workflow_delivery.make_discord_workflow_poster(
        world.sm,
        settings=world.settings,
        links=no_links,
        fetch_channel=fetch,
        open_dm=AsyncMock(),
    )
    assert await poll_once(
        world.sm, platform="discord", post=JobPoster(no_routine, poster), now=NOW
    )
    assert fetched == [111], f"the card is edited where it was posted: {fetched}"
    assert edited and edited[0].startswith("Approved"), edited


async def test_a_bot_discord_will_not_let_post_is_told_apart_not_raised(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing Permissions (50013) at the first send is a note the owner can read."""

    async def forbidden(*_: object, **__: object) -> object:
        response = SimpleNamespace(status=403, reason="Forbidden")
        raise discord.Forbidden(cast("Any", response), {"code": 50013, "message": "Missing"})

    monkeypatch.setattr(discord.Thread, "send", forbidden)
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "Hi"}}}
    assert await _all_delivered(db_session, nodes, monkeypatch) == ()
    outcomes = await db_session.execute(
        text("SELECT kind, note FROM workflow_deliveries ORDER BY kind")
    )
    assert list(outcomes) == [
        ("finish", "bot_missing_permissions"),
        ("notice", "destination_unavailable"),
    ]


@pytest.mark.parametrize(
    ("access", "status", "note", "message"),
    [
        (False, "refused", "creator_cannot_post", "cannot post there"),
        (None, "failed", "creator_access_unavailable", "could not check"),
    ],
)
async def test_workflow_reports_failed_check_separately_from_a_posting_refusal(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, access, status, note, message
) -> None:
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "Hi"}}}
    assert await _all_delivered(db_session, nodes, monkeypatch, creator_post_access=access) == ()
    outcome = await db_session.execute(
        text("SELECT status, note FROM workflow_deliveries WHERE kind = 'finish'")
    )
    assert list(outcome) == [(status, note)]
    assert message in note_words(note)


@pytest.mark.parametrize(
    ("membership", "status", "note"),
    [(False, "refused", "invoker_not_allowed"), (None, "failed", "creator_access_unavailable")],
)
async def test_workflow_withholds_a_post_when_guild_membership_is_unverified(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, membership, status, note
) -> None:
    nodes = {"f": {"kind": "finish", "deliver": {"to": "home", "message": "Hi"}}}
    assert await _all_delivered(db_session, nodes, monkeypatch, guild_membership=membership) == ()
    outcome = await db_session.execute(
        text("SELECT status, note FROM workflow_deliveries WHERE kind = 'finish'")
    )
    assert list(outcome) == [(status, note)]


async def _in_channel(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    nodes: dict[str, Any],
    gone: set[int],
) -> tuple[DiscordSurfaceHarness, World, Callable[[], Awaitable[int]]]:
    """A world whose home is the offline text channel, and a poll that delivers into it.
    Threads in `gone` were deleted: fetching one is a 404."""
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    channel = harness.thread.parent
    assert isinstance(channel, discord.TextChannel)
    world = await make_world(
        db_session, nodes, next(iter(nodes)), home=str(channel.id), workspace_id="100"
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="103", tenant=tenant, account=owner
    )
    await db_session.commit()

    async def fetch(channel_id: int) -> object:
        if channel_id in gone:
            raise discord.NotFound(cast("Any", SimpleNamespace(status=404, reason="")), "gone")
        return channel if channel_id == channel.id else harness.thread

    async def may_post(channel: object, source: object, user_id: int) -> bool:
        return True

    async def membership(tenant_id: object, guild_id: object, user_id: object) -> Membership:
        return Membership(is_member=True)

    async def no_dm(guild_id: int, user_id: int) -> discord.abc.Messageable:
        raise AssertionError("these posts go to the channel")

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def no_links(*_: object) -> None:
        return None

    monkeypatch.setattr(workflow_delivery, "creator_may_post", may_post)
    poster = workflow_delivery.make_discord_workflow_poster(
        world.sm,
        settings=world.settings,
        links=no_links,
        fetch_channel=fetch,
        open_dm=no_dm,
        membership_resolver=CachedMembershipResolver(membership),
        output_client=cast("Any", SimpleNamespace()),
        client=cast("Any", SimpleNamespace()),
    )
    job = JobPoster(no_routine, poster)
    return harness, world, lambda: poll_once(world.sm, platform="discord", post=job, now=NOW)


async def test_a_deleted_titled_thread_is_made_again(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    deliver = {"to": "home", "thread": "Weekly", "message": "Run ${{ run.number }}"}
    gone: set[int] = set()
    harness, world, poll = await _in_channel(
        db_session, monkeypatch, {"f": {"kind": "finish", "deliver": deliver}}, gone
    )
    made: list[str] = []

    async def create_thread(self: object, *, name: str, **_: object) -> discord.Thread:
        made.append(name)
        gone.discard(harness.thread.id)
        return harness.thread

    async def none(channel: object, title: str) -> None:
        return None

    monkeypatch.setattr(discord.TextChannel, "create_thread", create_thread)
    monkeypatch.setattr(workflow_delivery, "find_thread", none)
    await world.run()
    assert await poll()
    gone.add(harness.thread.id)
    await world.run()
    assert await poll()
    assert made == ["Weekly", "Weekly"], "the deleted thread was made again, not left unavailable"
    assert len(harness.gateway.surviving_messages()) == 2, "both runs were posted"


async def test_an_ask_whose_thread_cannot_be_opened_is_still_recorded(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    nodes = {
        "ok": {"kind": "approval", "approvers": ["thread"], "deliver": "thread", "next": "f"},
        "f": {"kind": "finish"},
    }
    harness, world, poll = await _in_channel(db_session, monkeypatch, nodes, set())
    assert harness.thread.parent is not None
    harness.gateway.channel_id = harness.thread.parent.id

    tried: list[str] = []

    async def refuse(self: object, *, name: str, **_: object) -> discord.Thread:
        tried.append(name)
        raise discord.HTTPException(cast("Any", SimpleNamespace(status=403, reason="")), "no")

    monkeypatch.setattr(discord.Message, "create_thread", refuse)
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    assert await poll()
    async with world.sm() as s:
        [post] = await workflow_waits.posts_of_wait(s, wait_id)
    assert tried and post.thread_id is None and post.message_id, (
        "the card is recorded, answerable by reply"
    )
