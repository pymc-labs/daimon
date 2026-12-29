"""Slack posts a workflow's Finish result and owner notice through the shared poller."""

from __future__ import annotations

import re
import time
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.slack import workflow_delivery
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core import routine_delivery
from daimon.core.agent_identity import AgentIdentity
from daimon.core.config import AgentIdentitySettings
from daimon.core.delivery import DeliveryOutcome, JobPoster, poll_once
from daimon.core.stores import accounts, tenants, workflow_deliveries
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.file_uploads import WORKFLOW_OUTPUT_PREFIX, stage_upload
from daimon.core.workflows import runs
from daimon.core.workflows.post_step import PostStepExecutor
from daimon.testing.factories import make_platform_principal
from daimon.testing.platform_surface import SurfaceRecorder
from daimon.testing.slack_surface import OfflineSlackClient
from daimon.testing.slack_surface import _decode as decode  # pyright: ignore[reportPrivateUsage]
from daimon.testing.workflows import NOW, World, make_world
from slack_sdk.web.async_slack_response import AsyncSlackResponse
from sqlalchemy.ext.asyncio import AsyncSession

FINISH: dict[str, Any] = {
    "t": {"kind": "transform", "set": {"n": "${{ inputs.n }}"}, "next": "f"},
    "f": {"kind": "finish", "deliver": {"to": "home", "message": "Done <!channel> for <@U7>"}},
}
FAILS: dict[str, Any] = {"f": {"kind": "finish", "outcome": "failed"}}


class ChannelClient(OfflineSlackClient):
    """The offline surface, plus the reads the channel check makes; thread replies are kept."""

    def __init__(self, recorder: SurfaceRecorder) -> None:
        super().__init__(recorder)
        self.replies: list[dict[str, Any]] = []
        self.uploads: list[dict[str, Any]] = []
        self.bot_is_member = True
        self.root_gone = False

    async def files_upload_v2(self, **kwargs: Any) -> AsyncSlackResponse:
        """One upload as the SDK's call returns it: its message shared into the channel."""
        self.uploads.append(kwargs)
        shares = {"public": {"C0HOME": [{"ts": "7.7"}]}}
        return AsyncSlackResponse(
            client=self,
            http_verb="POST",
            api_url="",
            req_args={},
            data={"ok": True, "files": [{"id": "F1", "shares": shares}]},
            headers={},
            status_code=200,
        )

    async def api_call(self, api_method: str, **kwargs: Any) -> AsyncSlackResponse:
        body = cast("dict[str, Any]", kwargs.get("json") or kwargs.get("data") or {})
        reads: dict[str, dict[str, Any]] = {
            "conversations.info": {"channel": {"id": "C0HOME", "is_member": self.bot_is_member}},
            "users.info": {"user": {"id": "U1"}},
            "chat.getPermalink": {"permalink": "https://slack.example/p"},
            "conversations.replies": {"messages": [{"ts": "1.0", "text": "root"}]},
        }
        if self.root_gone:
            reads["conversations.replies"] = {"messages": [{"ts": "1.0", "subtype": "tombstone"}]}
        if api_method == "chat.postMessage" and body.get("thread_ts"):
            self.replies.append(body)
            reads[api_method] = {"ts": f"9.{len(self.replies)}"}
        if api_method not in reads:
            return await super().api_call(api_method, **kwargs)
        data = {"ok": True} | reads[api_method]
        return AsyncSlackResponse(
            client=self,
            http_verb="POST",
            api_url="",
            req_args={},
            data=data,
            headers={},
            status_code=200,
        )


async def _world(db_session: AsyncSession, nodes: dict[str, Any]) -> World:
    world = await make_world(db_session, nodes, next(iter(nodes)), platform="slack", home="C0HOME")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    await db_session.commit()
    return world


def _client(destination_id: str = "C0HOME") -> ChannelClient:
    recorder = SurfaceRecorder(
        evidence_id="wf",
        destination_id=destination_id,
        thread_id=None,
        clock=time.monotonic,
        decode=decode,
    )
    return ChannelClient(recorder)


async def _deliver(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    client: ChannelClient | None = None,
    *,
    expected_claims: int = 1,
) -> SurfaceRecorder:
    client = client or _client()

    async def resolve(runtime: object, *, team_id: str) -> object:
        return client

    monkeypatch.setattr(workflow_delivery, "resolve_web_client", resolve)
    runtime = cast(
        SlackRuntime,
        SimpleNamespace(
            sessionmaker=world.sm,
            settings=world.settings,
            anthropic=MagicMock(),
            deployment_default=MagicMock(),
            resolver_cache=MagicMock(),
        ),
    )

    async def no_routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    poster = JobPoster(no_routine, workflow_delivery.make_slack_workflow_poster(runtime))
    assert await poll_once(world.sm, platform="slack", post=poster, now=NOW) == expected_claims
    return client.recorder


async def test_a_finish_posts_to_home_without_broadcasting(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await _world(db_session, FINISH)
    await world.run(inputs={"n": 1})
    [message] = (await _deliver(world, monkeypatch)).surviving_messages()
    assert message.body_texts == ('Done @channel for <@U7>\nfrom the workflow "T"',), message


async def test_a_failed_run_sends_the_owner_an_error_card(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await _world(db_session, FAILS)
    await world.share()
    await world.run()
    [message] = (await _deliver(world, monkeypatch)).surviving_messages()
    title, facts = message.card_texts
    assert title == "\N{CROSS MARK} *T failed*", message
    assert re.fullmatch(
        r"Run: 1\nFailed: <!date\^\d+\^\{date_short_pretty\} at \{time\}\|[^>]+>\nStep: F\n"
        r"Cause: The workflow ends as failed at this step\.",
        facts,
    ), "one fact a line, the time in the reader's own zone"


def test_a_notice_opens_its_run_and_shows_a_cause_as_written() -> None:
    facts = "Failed: <!date^1^{time}|1970-01-01 00:00 UTC>\nCause: <!channel> & <b>"
    card = workflow_delivery._notice_fields("T failed", facts, "https://daimon.example/r")  # pyright: ignore[reportPrivateUsage]
    [_, section, actions] = card["blocks"]
    assert section["text"]["text"] == (
        "Failed: <!date^1^{time}|1970-01-01 00:00 UTC>\nCause: &lt;!channel&gt; &amp; &lt;b&gt;"
    ), "only the time stays live"
    [button] = actions["elements"]
    assert (button["text"]["text"], button["url"]) == ("Open run", "https://daimon.example/r")


async def test_a_titled_post_goes_under_one_title_post_and_says_where(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    deliver = {"to": "home", "thread": "Weekly", "message": "Run ${{ run.number }}"}
    world = await _world(db_session, {"f": {"kind": "finish", "deliver": deliver}})
    client = _client()
    run = await world.run()
    await _deliver(world, monkeypatch, client)
    await world.run()
    [title] = (await _deliver(world, monkeypatch, client)).surviving_messages()
    assert title.body_texts == ("Weekly",), title
    replies = [(r["thread_ts"], str(r["text"]).split("\n")[0]) for r in client.replies]
    assert replies == [(title.message_id, "Run 1"), (title.message_id, "Run 2")], (
        "both runs post under the one title post"
    )
    async with world.sm() as s:
        assert await workflow_deliveries.opened_threads(s, run.id) == {
            f"C0HOME:{title.message_id}"
        }, "the post says which thread it went to"


async def test_a_deleted_title_post_is_made_again_and_the_post_goes_under_it(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    deliver = {"to": "home", "thread": "Weekly", "message": "Run ${{ run.number }}"}
    world = await _world(db_session, {"f": {"kind": "finish", "deliver": deliver}})
    client = _client()
    await world.run()
    await _deliver(world, monkeypatch, client)
    client.root_gone = True
    await world.run()
    titles = (await _deliver(world, monkeypatch, client)).surviving_messages()
    assert [t.body_texts for t in titles] == [("Weekly",), ("Weekly",)], "a new title post"
    assert client.replies[-1]["thread_ts"] == titles[-1].message_id, "the run is under the new one"


async def test_an_ask_update_with_no_recorded_ask_is_sent_as_a_new_message(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await _world(db_session, {"f": {"kind": "finish"}})
    run = await world.run()
    async with world.sm.begin() as s:
        await workflow_deliveries.queue_delivery(
            s,
            tenant_id=world.tenant_id,
            workflow_id=run.workflow_id,
            run_id=run.id,
            kind="ask_update",
            target={"kind": "edit", "channel_id": "C0HOME", "thread_id": None, "message_id": ""},
            payload={"text": "## Approve?\n\nAnswered by Sam.", "files": [], "update": True},
        )
    client = _client()
    messages = (await _deliver(world, monkeypatch, client)).surviving_messages()
    assert any("Answered by Sam" in str(m) for m in messages), messages


async def _with_files(db_session: AsyncSession) -> World:
    """A Finish whose message carries a file that is stored and one that is gone."""
    deliver = {"to": "home", "message": "## Report", "files": "${{ steps.a.files }}"}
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


async def test_files_follow_the_message_and_an_unreadable_one_is_a_line(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, client = await _with_files(db_session), _client()
    [message, note] = (await _deliver(world, monkeypatch, client)).surviving_messages()
    assert message.body_texts[0].startswith("## Report"), "the rich message goes first"
    [upload] = client.uploads
    assert (upload["filename"], upload["content"], upload["channel"]) == (
        "report.csv",
        b"a,b\n",
        "C0HOME",
    ), "the stored file follows it"
    assert note.body_texts == ("`gone.csv` could not be sent. Ask the workflow's owner for it.",), (
        "the gone file is a line, and the post is still delivered"
    )


#: A Post under an agent, and the face agent identity gives it.
AS_AGENT: dict[str, Any] = {
    "p": {"kind": "post", "to": "home", "message": "Hi", "as_agent": "deal-desk", "next": "f"},
    "f": {"kind": "finish"},
}
FACE = AgentIdentity(name="Deal Desk", avatar_url="https://faces.example/d.png", builtin=False)


def faced(monkeypatch: pytest.MonkeyPatch) -> None:
    """The agent's records, as agent identity reads them for a post."""
    agent = SimpleNamespace(id="agent_d", metadata={})
    monkeypatch.setattr(routine_delivery, "find_agent_by_daimon_tag", AsyncMock(return_value=agent))
    monkeypatch.setattr(routine_delivery, "agent_display_name", AsyncMock(return_value="Deal Desk"))
    monkeypatch.setattr(routine_delivery, "resolve_agent_identity", AsyncMock(return_value=FACE))


@pytest.mark.parametrize("on", [True, False], ids=["identity-on", "identity-off"])
async def test_a_post_as_an_agent_goes_out_under_its_name_and_face_where_identity_is_on(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, on: bool
) -> None:
    faced(monkeypatch)
    real = workflow_delivery.post_as_agent
    seen: list[AgentIdentity | None] = []

    async def post(client: Any, identity: AgentIdentity | None, **kw: Any) -> Any:
        seen.append(identity)
        return await real(client, identity, **kw)

    monkeypatch.setattr(workflow_delivery, "post_as_agent", post)
    world = await _world(db_session, AS_AGENT)
    world.settings = world.settings.model_copy(
        update={"agent_identity": AgentIdentitySettings(enabled=on)}
    )
    claimed = await world.claim((await world.run()).id, "p")
    posts = {"post": PostStepExecutor(world.sm)}
    await runs.execute(world.sm, world.settings, posts, claimed, clock=lambda: NOW)
    [message] = (await _deliver(world, monkeypatch)).surviving_messages()
    assert message.body_texts[0].startswith("Hi"), message
    face = [(i.name, i.avatar_url) for i in seen if i is not None and not i.builtin]
    assert face == ([("Deal Desk", FACE.avatar_url)] if on else []), (on, seen)


@pytest.mark.parametrize("case", ["bad_id", "bot_not_in_channel"])
async def test_a_place_slack_cannot_post_in_is_told_apart_from_one_that_is_gone(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    world = await make_world(
        db_session,
        FINISH,
        "t",
        platform="slack",
        home="not an id" if case == "bad_id" else "C0HOME",
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    await db_session.commit()
    await world.run(inputs={"n": 1})
    client = _client(destination_id="D0OWNER")
    client.bot_is_member = case != "bot_not_in_channel"
    open_dm = AsyncMock(return_value={"channel": {"id": "D0OWNER"}})
    monkeypatch.setattr(client, "conversations_open", open_dm)
    recorder = await _deliver(world, monkeypatch, client, expected_claims=2)
    [notice] = recorder.surviving_messages()
    open_dm.assert_awaited_once_with(users="U1")
    assert notice.destination_id == "D0OWNER"
    expected = {
        "bad_id": ("destination_invalid", "The place to post is not a valid channel id"),
        "bot_not_in_channel": ("bot_not_in_channel", "Daimon is not in that channel"),
    }
    note, reason = expected[case]
    assert await world.delivery_notes() == [note]
    assert reason in " ".join(notice.card_texts)


async def _with_big_file(db_session: AsyncSession) -> World:
    """A Finish whose message names a 150 MB file."""
    deliver = {"to": "home", "message": "Report", "files": "${{ steps.a.files }}"}
    nodes = {"a": {"kind": "agent", "instructions": "Make it", "next": "f"}}
    world = await _world(db_session, nodes | {"f": {"kind": "finish", "deliver": deliver}})
    big = {"file_id": "f2", "filename": "big.zip", "mime_type": "application/zip"}
    await world.run_with_files([big | {"size_bytes": 150 * 2**20}])
    return world


async def test_a_file_cut_for_size_is_a_warning_on_the_run(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Daimon's own ceiling (200 MB) keeps a larger file out of any post's payload, so lower it.
    monkeypatch.setattr(workflow_delivery, "SLACK_MAX_BYTES_PER_FILE", 100 * 2**20)
    world = await _with_big_file(db_session)
    [message] = (await _deliver(world, monkeypatch)).surviving_messages()
    assert "can't be attached here" in message.body_texts[0], "the post says so"
    assert await world.warnings() == [
        {
            "warning": "post_cut",
            "message": "`big.zip` (150 MB) was too large to attach, so the post went without it.",
        }
    ], "the run's ledger says the post went without the file"
