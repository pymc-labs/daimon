"""Chat answers to workflow asks: files a reply carries reach the wait and later steps."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

import pytest
from daimon.core._models import WorkflowWait
from daimon.core.stores import tenants, web_identities, workflow_deliveries, workflow_waits
from daimon.core.stores.accounts import get_account
from daimon.core.workflows import answers, asks, engine, runs, waits
from daimon.testing.factories import make_account, make_platform_principal, make_web_person
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.workflows import NOW, World, make_world
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic
from pydantic import JsonValue
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

ASK = {
    "kind": "approval",
    "approvers": ["thread"],
    "deliver": "thread",
    "answer": "text",
    "next": "f",
}


async def test_a_thread_answer_keeps_its_files_on_the_wait_and_the_step(
    db_session: AsyncSession,
) -> None:
    nodes = {"ok": ASK, "f": {"kind": "finish", "output": "${{ steps.ok.files }}"}}
    world = await make_world(db_session, nodes, "ok", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    await make_platform_principal(db_session, platform="discord", external_id="7", tenant=tenant)
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    async with world.sm.begin() as s:
        await workflow_waits.record_post(
            s,
            tenant_id=world.tenant_id,
            wait_id=wait_id,
            platform="discord",
            channel_id="C1",
            thread_id="T1",
            message_id="M1",
            addressee_account_id=None,
        )
    state = FakeSessionsState(ma=FakeMAState())
    client = build_fake_anthropic(make_fake_sessions_handler(state))

    async def ingest() -> list[dict[str, JsonValue]]:
        return await answers.ingest_files(
            client, [answers.Attachment("notes.txt", "text/plain", b"hello")]
        )

    reply = answers.Reply(
        platform="discord",
        tenant_ids=(world.tenant_id,),
        author="7",
        message_id="M2",
        text="Ship it",
        thread_id="T1",
        files=ingest,
    )
    other = replace(reply, thread_id="T2")
    replied = replace(reply, thread_id=None, reply_to="M1")
    asks_here = [await answers.awaits_reply(world.sm, said) for said in (reply, other, replied)]
    assert asks_here == [True, False, True], "asked only, by thread or by the post replied to"
    claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
    assert claimed is not None and claimed.status == "answered", claimed
    assert await answers.awaits_reply(world.sm, reply), "answered, and still the ask's"
    [(file_id, (meta, content))] = state.files.items()
    assert (meta.filename, content) == ("notes.txt", b"hello"), "the file is uploaded once"
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
    assert wait is not None and wait.answer_files, "the wait keeps the answer's files"
    assert wait.answer_files[0]["file_id"] == file_id, wait.answer_files
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, list) and output == wait.answer_files, (
        "later steps read the answer's files"
    )


async def test_a_reply_with_no_words_to_a_question_is_told_to_write_some(
    db_session: AsyncSession,
) -> None:
    nodes = {"ok": ASK, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ok", home="C1")
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    async with world.sm.begin() as s:
        await workflow_waits.record_post(
            s, tenant_id=world.tenant_id, wait_id=wait_id, platform="discord",
            channel_id="C1", thread_id="T1", message_id="M1",
            addressee_account_id=None,
        )  # fmt: skip
    reply = answers.Reply(
        platform="discord", tenant_ids=(world.tenant_id,), author="7", message_id="M2",
        text="", thread_id="T1",
    )  # fmt: skip
    claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
    assert claimed is not None and claimed.text == (
        "Write your answer in words, or use the Answer button."
    ), claimed


async def test_a_reply_in_a_thread_of_item_asks_answers_the_ask_it_replies_to(
    db_session: AsyncSession,
) -> None:
    """Items' asks can share a thread: a reply finds its own item; a message that replies to
    none gets a hint while several are open, and answers the last one left."""
    ask = {k: v for k, v in ASK.items() if k not in ("answer", "next")}
    each = {"kind": "for_each", "items": "${{ [1, 2] }}", "do": ask, "concurrency": 2}
    nodes = {"ask": each | {"next": "f"}, "f": {"kind": "finish", "output": "${{ steps.ask }}"}}
    world = await make_world(db_session, nodes, "ask", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    await make_platform_principal(db_session, platform="discord", external_id="7", tenant=tenant)
    run = await world.run()
    for index in (0, 1):
        wait_id = await world.park(run.id, f"ask[{index}]")
        async with world.sm.begin() as s:
            await workflow_waits.record_post(
                s, tenant_id=world.tenant_id, wait_id=wait_id, platform="discord",
                channel_id="C1", thread_id="T1", message_id=f"M{index}", addressee_account_id=None,
            )  # fmt: skip

    async def reply(message_id: str, reply_to: str | None) -> tuple[str | None, list[str]]:
        said = answers.Reply(
            platform="discord", tenant_ids=(world.tenant_id,), author="7",
            message_id=message_id, text="approve", thread_id="T1", reply_to=reply_to,
        )  # fmt: skip
        claimed = await answers.claim_reply(world.sm, world.settings, said, now=NOW)
        assert claimed is not None, "every message here answers or is told how"
        items = await world.items(run.id)
        return claimed.status, [items[f"ask[{i}]"].status for i in (0, 1)]

    assert await reply("R0", None) == ("hint", ["waiting", "waiting"]), "no ask is guessed"
    assert await reply("R1", "M0") == ("answered", ["succeeded", "waiting"]), "its own item"
    assert await reply("R2", None) == ("answered", ["succeeded", "succeeded"]), "the last one"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("found_by", ["thread", "reply"])
async def test_a_message_answers_one_ask_however_often_it_is_delivered(
    db_session: AsyncSession, platform: answers.Chat, found_by: str
) -> None:
    """Two people must approve "a"; then "b" is asked in the same thread. A message with the same
    id in another thread is another message."""
    ask = {k: v for k, v in ASK.items() if k not in ("answer", "next")}
    nodes = {
        "a": ask | {"min_approvals": 2, "next": "b"},
        "b": ask | {"next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a", home="C1", platform=platform)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    for person in ("7", "8"):
        account = await make_account(db_session, tenant=tenant)
        await make_platform_principal(
            db_session, platform=platform, external_id=person, tenant=tenant, account=account
        )
    await db_session.commit()
    run = await world.run()

    async def post(key: str, thread: str, of: uuid.UUID = run.id) -> uuid.UUID:
        wait_id = await world.park(of, key)
        async with world.sm.begin() as s:
            await workflow_waits.record_post(
                s, tenant_id=world.tenant_id, wait_id=wait_id, platform=platform,
                channel_id="C1", thread_id=thread, message_id=f"ask-{key}",
                addressee_account_id=None,
            )  # fmt: skip
        return wait_id

    async def deliver(author: str, *, edited: bool = False, thread: str = "T1") -> str | None:
        reply = answers.Reply(
            platform=platform, tenant_ids=(world.tenant_id,), author=author,
            message_id=f"m{author}", text="approve", thread_id=thread,
            reply_to="ask-a" if found_by == "reply" else None, edited=edited,
        )  # fmt: skip
        awaited = await answers.awaits_reply(world.sm, reply)
        claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
        assert awaited is (claimed is not None), "it says what the claim would do"
        assert claimed is None or claimed.status != "repeat" or claimed == answers.Claimed("repeat")
        return None if claimed is None else claimed.status

    await post("a", "T1" if found_by == "thread" else "T0")
    assert await deliver("7") == "answered"
    assert await deliver("7") == "repeat", "while the ask still waits for the other person"
    assert await deliver("8") == "answered"
    assert await deliver("8") == "repeat", "with nothing open"
    b = await post("b", "T1")
    assert [await deliver("7"), await deliver("8")] == ["repeat", "repeat"]
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, b)
    assert wait is not None and wait.status == "waiting", "nobody answered this one"
    if found_by == "thread":
        await post("a", "T2", (await world.run()).id)
        assert await deliver("7", thread="T2") == "answered", "another message, for this ask"
    assert await deliver("7", edited=True) == "answered", "its new words are for what is open"


async def _thread_of_asks(db_session: AsyncSession, opened: list[datetime]) -> tuple[World, Any]:
    """Asks opened at these times in one thread, where "7" and "8" may answer: the world, and
    what each has come to."""
    ask = {k: v for k, v in ASK.items() if k not in ("answer", "next")}
    each = {"kind": "for_each", "items": f"${{{{ {[*range(len(opened))]} }}}}", "do": ask}
    nodes = {"ask": each | {"concurrency": 3, "next": "f"}, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ask", home="C1", platform="teams")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    for person in ("7", "8"):
        account = await make_account(db_session, tenant=tenant)
        await make_platform_principal(
            db_session, platform="teams", external_id=person, tenant=tenant, account=account
        )
    await db_session.commit()
    run = await world.run()
    for index, at in enumerate(opened):
        wait_id = await world.park(run.id, f"ask[{index}]")
        async with world.sm.begin() as s:
            await s.execute(
                update(WorkflowWait).where(WorkflowWait.id == wait_id).values(opened_at=at)
            )
            await workflow_waits.record_post(
                s, tenant_id=world.tenant_id, wait_id=wait_id, platform="teams",
                channel_id="C1", thread_id="T1", message_id=f"M{index}", addressee_account_id=None,
            )  # fmt: skip

    async def statuses() -> list[str]:
        items = await world.items(run.id)
        return [items[f"ask[{i}]"].status for i in range(len(opened))]

    return world, statuses


def _approves(world: World, message_id: str, author: str = "7", **given: Any) -> answers.Reply:
    return answers.Reply(
        platform="teams", tenant_ids=(world.tenant_id,), author=author,
        message_id=message_id, text="approve", thread_id="T1", **given,
    )  # fmt: skip


async def test_a_reply_with_its_time_sees_the_asks_open_then(db_session: AsyncSession) -> None:
    """One sent before both asks is not theirs, and gets no hint; one sent between them
    answers the older, without counting the newer."""
    opened = [NOW - timedelta(minutes=5), NOW - timedelta(minutes=1)]
    world, statuses = await _thread_of_asks(db_session, opened)

    async def reply(sent_at: datetime) -> tuple[str | None, list[str]]:
        said = _approves(world, sent_at.isoformat(), sent_at=sent_at)
        awaited = await answers.awaits_reply(world.sm, said)
        claimed = await answers.claim_reply(world.sm, world.settings, said, now=sent_at)
        assert awaited is (claimed is not None), "it says what the claim would do"
        return None if claimed is None else claimed.status, await statuses()

    assert await reply(NOW - timedelta(minutes=6)) == (None, ["waiting", "waiting"])
    assert await reply(NOW - timedelta(minutes=3)) == ("answered", ["succeeded", "waiting"])
    assert await reply(NOW - timedelta(minutes=2)) == (None, ["succeeded", "waiting"])
    assert await reply(opened[1]) == ("answered", ["succeeded", "succeeded"]), "open by then"


async def test_a_reply_that_fitted_two_asks_does_not_get_the_one_that_is_left(
    db_session: AsyncSession,
) -> None:
    """Written while two were open, read back when one of them is over and a third is open."""
    world, statuses = await _thread_of_asks(
        db_session, [NOW - timedelta(minutes=ago) for ago in (5, 4, 1)]
    )
    other = _approves(world, "other", "8", reply_to="M1")
    closed = await answers.claim_reply(
        world.sm, world.settings, other, now=NOW - timedelta(minutes=2)
    )
    assert closed is not None and closed.status == "answered"

    old = _approves(world, "old", sent_at=NOW - timedelta(minutes=3))
    claimed = await answers.claim_reply(world.sm, world.settings, old, now=NOW)
    assert claimed is not None and claimed.status == "hint", "as when it was sent"
    assert await statuses() == ["waiting", "succeeded", "waiting"]


@pytest.mark.parametrize("only_asked", [True, False])
async def test_an_answer_saved_between_the_two_looks_is_seen(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    only_asked: bool,
) -> None:
    """Two deliveries at once: the other one's answer is saved after the first look."""
    world, statuses = await _thread_of_asks(db_session, [NOW])
    # Each delivery on its own connection.
    world.sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    said, looks = _approves(world, "m7"), list[str]()

    def then_the_other(name: str) -> None:
        look = getattr(workflow_waits, name)

        async def looked(*args: Any, **kwargs: Any) -> Any:
            found = await look(*args, **kwargs)
            looks.append(name)
            if len(looks) == 1:
                other = await answers.claim_reply(world.sm, world.settings, said, now=NOW)
                assert other is not None and other.status == "answered"
            return found

        monkeypatch.setattr(workflow_waits, name, looked)

    then_the_other("list_open_posts_for")
    then_the_other("message_answered")
    if only_asked:
        assert await answers.awaits_reply(world.sm, said), "so it is not kept as chat"
    else:
        claimed = await answers.claim_reply(world.sm, world.settings, said, now=NOW)
        assert claimed == answers.Claimed("repeat"), "so no run and no turn follow"
    assert await statuses() == ["succeeded"]


async def test_a_role_approver_answers_by_the_groups_of_their_sign_ins(
    db_session: AsyncSession,
) -> None:
    """`role:finance` admits a person whose web sign-in carries the finance group."""
    nodes = {"ok": ASK | {"approvers": ["role:finance"]}, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ok", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="7", tenant=tenant
    )
    account = await get_account(db_session, principal.account_id)
    assert account is not None
    person = await make_web_person(db_session, tenant=tenant, account=account)
    await web_identities.link_identity(
        db_session,
        tenant_id=tenant.id,
        person_id=person.id,
        provider="oidc",
        issuer="https://idp.example.com",
        subject="s7",
        label="seven",
        groups=["finance"],
    )
    await db_session.commit()
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    async with world.sm.begin() as s:
        await workflow_waits.record_post(
            s,
            tenant_id=world.tenant_id,
            wait_id=wait_id,
            platform="discord",
            channel_id="C1",
            thread_id="T1",
            message_id="M1",
            addressee_account_id=None,
        )
    reply = answers.Reply(
        platform="discord",
        tenant_ids=(world.tenant_id,),
        author="7",
        message_id="M2",
        text="Ship it",
        thread_id="T1",
    )
    claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
    assert claimed is not None and claimed.status == "answered", claimed


async def test_a_press_decides_only_the_wait_its_button_names_in_its_channel(
    db_session: AsyncSession,
) -> None:
    """Slack ids are unique per channel: two asks posted as one ts stay apart."""
    approve = {k: v for k, v in ASK.items() if k != "answer"} | {"approvers": ["owner"]}
    nodes = {"ok": approve, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ok", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    first, second = await world.run(), await world.run()
    waits = [await world.park(first.id, "ok"), await world.park(second.id, "ok")]
    async with world.sm.begin() as s:
        for wait_id, channel in zip(waits, ("C1", "C2"), strict=True):
            await workflow_waits.record_post(
                s,
                tenant_id=world.tenant_id,
                wait_id=wait_id,
                platform="slack",
                channel_id=channel,
                thread_id=None,
                message_id="1700000000.000100",
                addressee_account_id=None,
            )

    def at(wait_id: uuid.UUID, channel: str) -> answers.Pressed:
        return answers.Pressed("slack", (world.tenant_id,), channel, "1700000000.000100", wait_id)

    wrong = await answers.press(
        world.sm, world.settings, at=at(waits[0], "C2"), author="U1", route="approve", now=NOW
    )
    assert wrong.status == "hint", f"no ask of that wait in that channel: {wrong}"
    pressed = await answers.press(
        world.sm, world.settings, at=at(waits[1], "C2"), author="U1", route="approve", now=NOW
    )
    assert pressed.status == "answered", pressed
    assert (await world.get(first.id)).status == "waiting", "the other channel's ask is open"
    assert (await world.get(second.id)).status == "succeeded", "the pressed ask decided"


async def test_the_question_says_how_it_ended_and_names_no_one_to_themselves(
    db_session: AsyncSession,
) -> None:
    """Asked in two DMs and a channel: the person who answers reads their answer alone in
    theirs, at once and from the queue; everyone else reads who gave it."""
    nodes = {
        "ok": {"kind": "approval", "approvers": ["owner"], "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "ok", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="discord", external_id="7", tenant=tenant, account=owner
    )
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    places = {"mine": world.owner, "theirs": other.id, "channel": None}
    async with world.sm.begin() as s:
        for place, account in places.items():
            await workflow_waits.record_post(
                s,
                tenant_id=world.tenant_id,
                wait_id=wait_id,
                platform="discord",
                channel_id=place,
                thread_id=None,
                message_id=f"m-{place}",
                addressee_account_id=account,
            )

    async def press(author: str) -> answers.Claimed:
        at = answers.Pressed("discord", (world.tenant_id,), "mine", "m-mine", wait_id)
        return await answers.press(
            world.sm, world.settings, at=at, author=author, route="approve", now=NOW
        )

    stranger = await press("99")
    assert stranger.text and stranger.update is None, "a refused press hears why"
    pressed = await press("7")
    assert pressed.text is None and pressed.update is not None, pressed
    said: dict[str, str] = {}
    async with world.sm() as s:
        for d in await workflow_deliveries.deliveries_of_wait(s, wait_id):
            if d.kind == "ask_update":
                said[d.target["channel_id"]] = d.payload["text"].split("\n\n")[-1]
    assert said["mine"] == "Approved.", said
    assert said["theirs"] == said["channel"] != "Approved.", said
    assert said["channel"].startswith("Approved by "), said
    assert pressed.update.payload["text"].endswith("\n\nApproved."), "the same words at once"
    assert (await press("7")).update == pressed.update, "a late press reads them again"


@pytest.mark.parametrize(
    ("end", "said"),
    [
        (engine.RunEnd("cancelled", reason="cancelled_by"), "Cancelled: the run was stopped."),
        (engine.RunEnd("cancelled", reason="replaced"), "Closed: a newer run replaced this one."),
        (engine.RunEnd("timed_out", reason="deadline"), "Not answered in time. The run ran out"),
    ],
)
async def test_a_question_whose_run_ended_says_so(
    db_session: AsyncSession, end: engine.RunEnd, said: str
) -> None:
    approve = {k: v for k, v in ASK.items() if k != "answer"}
    world = await make_world(db_session, {"ok": approve, "f": {"kind": "finish"}}, "ok", home="C1")
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    async with world.sm.begin() as s:
        await workflow_waits.record_post(
            s,
            tenant_id=world.tenant_id,
            wait_id=wait_id,
            platform="discord",
            channel_id="C1",
            thread_id=None,
            message_id="M1",
            addressee_account_id=None,
        )
    assert await runs.stop_run(world.sm, world.settings, run_id=run.id, end=end, now=NOW)
    async with world.sm() as s:
        update = await asks.update_of(s, wait_id, channel_id="C1", message_id="M1")
    assert update is not None and said in update.payload["text"], update


@pytest.mark.parametrize(
    ("platform", "existing", "message"),
    [
        ("discord", "T9", "M1"),
        ("slack", "C1:1.0", "2.0"),
        ("teams", "C1;messageid=9", "M1"),
    ],
)
async def test_only_a_reply_answers_an_ask_in_a_thread_the_run_did_not_open(
    db_session: AsyncSession, platform: answers.Chat, existing: str, message: str
) -> None:
    ask = {key: value for key, value in ASK.items() if key != "answer"}
    nodes = {"ok": ask, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ok", platform=platform, home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    await make_platform_principal(db_session, platform=platform, external_id="7", tenant=tenant)
    run = await world.run()
    wait_id = await world.park(run.id, "ok")

    async def post_in(thread: str) -> str | None:
        async with world.sm.begin() as s:
            [row] = await workflow_deliveries.deliveries_of_wait(s, wait_id)
            post = await asks.record_post(
                s, row, platform=platform, channel_id="C1", thread_id=thread,
                message_id=message, at=NOW,
            )  # fmt: skip
        assert post is not None
        return post.thread_id

    async def claim(text: str, reply_to: str | None = None, author: str = "7") -> str | None:
        reply = answers.Reply(
            platform=platform,
            tenant_ids=(world.tenant_id,),
            author=author,
            message_id=f"m{uuid.uuid4().hex[:6]}",
            text=text,
            thread_id=existing,
            reply_to=reply_to,
        )
        claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
        return None if claimed is None else claimed.status

    assert await post_in(existing) is None, "a thread the run did not open is not the ask's"
    assert await claim("lunch?") is None, "ordinary chat there stays chat: no hint, no refusal"
    assert await claim("lunch?", reply_to=message) == "hint", "a reply to the ask is for it"
    assert await claim("approve", reply_to=message, author="8") == "refused", "not admitted"
    async with world.sm.begin() as s:
        [row] = await workflow_deliveries.claim_deliveries(
            s, platform=platform, owner="w", now=NOW, lease=timedelta(minutes=1)
        )
        await workflow_deliveries.settle_delivery(
            s, row.id, owner="w", status="sent", now=NOW,
            placed={"thread": existing, "opened": True},
        )  # fmt: skip
    assert await post_in(existing) == existing, "a thread this run opened is the ask's"
    assert await claim("lunch?") == "hint", "any message in it is for the ask"
    assert await claim("approve") == "answered"


@pytest.mark.parametrize(
    ("text", "step"), [("Make the title shorter", "revise"), ("Approve, looks good", "done")]
)
async def test_a_reply_without_an_option_word_goes_to_otherwise(
    db_session: AsyncSession, text: str, step: str
) -> None:
    review = ASK | {"answer": "approve", "routes": {"approve": "done"}, "otherwise": "revise"}
    review.pop("next")
    finish = {"kind": "finish", "output": "${{ steps.ok.output.text }}"}
    nodes = {"ok": review, "revise": finish, "done": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "ok", home="C1")
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    await make_platform_principal(db_session, platform="discord", external_id="7", tenant=tenant)
    run = await world.run()
    wait_id = await world.park(run.id, "ok")
    async with world.sm.begin() as s:
        await workflow_waits.record_post(
            s,
            tenant_id=world.tenant_id,
            wait_id=wait_id,
            platform="discord",
            channel_id="C1",
            thread_id="T1",
            message_id="M1",
            addressee_account_id=None,
        )
    reply = answers.Reply(
        platform="discord",
        tenant_ids=(world.tenant_id,),
        author="7",
        message_id="M2",
        text=text,
        thread_id="T1",
    )
    claimed = await answers.claim_reply(world.sm, world.settings, reply, now=NOW)
    assert claimed is not None and claimed.status == "answered", claimed
    steps = await world.steps(run.id)
    ran = {k for k, v in steps.items() if v.status == "succeeded"}
    assert ran == {"ok", step}, {k: v.status for k, v in steps.items()}
    if step == "revise":
        assert steps["revise"].output == text, "the reply's text goes with it"


@pytest.mark.parametrize(
    ("text", "route", "comment"),
    [
        ("Always allow.", waits.ALWAYS, None),
        ("always", waits.ALWAYS, None),
        ("Always refuse this", None, None),
        ("always ask me first", None, None),
        ("always allow this one, but ask about others", None, None),
        ("allow", waits.APPROVE, None),
        ("Allow once", waits.APPROVE, None),
        ("refuse, because it is wrong", waits.REJECT, "because it is wrong"),
        ("reject", waits.REJECT, None),
    ],
)
def test_always_allow_is_typed_alone(text: str, route: str | None, comment: str | None) -> None:
    """A reply that only starts with "always" chooses nothing; the hint says what does."""
    routes = waits.route_labels(waits.routes_of(None, waits.OTHER_TOOLS), waits.OTHER_TOOLS)
    ask = {"shape": "approve", "routes": [{"name": n, "label": label} for n, label in routes]}
    got = answers._from_text(ask, text)  # pyright: ignore[reportPrivateUsage]
    assert (got and got.route, got and got.comment) == (route, comment)
    assert asks.reply_words(routes) == (
        "starting with refuse or allow once, or with only always allow"
    )


@pytest.mark.parametrize(
    ("text", "route", "comment"),
    [
        ("yes and post", "yes_and_post", None),
        ("Yes and post, thanks", "yes_and_post", "thanks"),
        ("yes, and thanks", "yes", "and thanks"),
        ("option b", "option_b", None),
        ("option_b", "option_b", None),
        ("no", "no", None),
    ],
)
def test_a_typed_option_is_the_longest_one_it_starts_with(
    text: str, route: str, comment: str | None
) -> None:
    labels = {"yes": "Yes", "yes_and_post": "Yes and post", "no": "No"}
    labels |= {"option_a": "Option A", "option_b": "Option B"}
    ask = {"shape": "choice", "routes": [{"name": n, "label": v} for n, v in labels.items()]}
    got = answers._from_text(ask, text)  # pyright: ignore[reportPrivateUsage]
    assert (got and got.route, got and got.comment) == (route, comment)
