"""`fix_post` and `delete_post` on Discord: each job through the new tool, every guard of
the older tool it stands for, the same result as that tool, and the delete's card.

Posts are made through the real send and thread impls and tidied against the same faked
Discord REST surface as `test_channel_tidy_discord.py`, whose world and fake are reused.
"""

from __future__ import annotations

import dataclasses
import importlib.util
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.tools import _outbound as outbound
from daimon.adapters.mcp.tools import channels as channels_module
from daimon.adapters.mcp.tools import own_tidy
from daimon.adapters.mcp.tools.channels import rename_thread_on_platform
from daimon.adapters.mcp.tools.discord import ChannelRow, ThreadRow
from daimon.adapters.mcp.tools.discord._send import (
    _send_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._threads import (
    _create_thread_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._tidy import (
    _archive_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_message_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_reply_impl,  # pyright: ignore[reportPrivateUsage]
    _edit_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.own_tidy import delete_post_impl, fix_post_impl
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.channel_tidy import record_turn_post
from daimon.core.security_audit import capture_decision
from daimon.core.stores.agent_posts import get_post, record_post
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _load(name: str) -> Any:
    path = Path(__file__).parent / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_own_tidy_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # its dataclasses resolve their module through sys.modules
    spec.loader.exec_module(module)
    return module


_turns = _load("test_channel_tidy_turn_posts")
_base = _turns._base
_FakeDiscord: Any = _base._FakeDiscord
_world = _base._world
patch_discord_http = _base.patch_discord_http
_GUILD: str = _base._GUILD
_CHANNEL: str = _base._CHANNEL
_THREAD: str = _base._THREAD
_CALLER: str = _base._CALLER
_OTHER_AGENT: str = _base._OTHER_AGENT
_ALL_PERMS: int = _base._ALL_PERMS
_MANAGE_THREADS = 1 << 34


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> Any:
    state = _FakeDiscord()
    patch_discord_http(monkeypatch, state.handle)
    return state


async def _post(world: Any, auth: Any, *, channel_id: str = _CHANNEL, text: str = "first draft"):
    return (await _send_message_impl(world.runtime, auth, channel_id=channel_id, content=text)).id


def _link(message_id: str, channel_id: str = _CHANNEL) -> str:
    return f"https://discord.com/channels/{_GUILD}/{channel_id}/{message_id}"


async def _tidied(world: Any, message_id: str) -> list[tuple[str, str, str]]:
    return [
        (r.tool_name or "", r.operation or "", r.outcome or "")
        for r in await world.audit()
        if r.target_message_id == message_id
    ]


# --- fix_post: each job --------------------------------------------------------------


async def test_fix_post_edits_your_post_shows_old_and_new_and_the_old_value_puts_it_back(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)
    before = fake.messages[message_id]["content"]

    fixed = await fix_post_impl(
        world.runtime, auth, message=message_id, text="second draft", origin_context_id=origin
    )

    assert (fixed.action, fixed.old, fixed.new) == ("edited", before, "second draft"), fixed
    assert fake.messages[message_id]["content"] == "second draft", "discord got the new text"
    assert fixed.old is not None
    back = await fix_post_impl(
        world.runtime, auth, message=message_id, text=fixed.old, origin_context_id=origin
    )
    assert fake.messages[message_id]["content"] == before, "the old value puts it back"
    assert back.old == "second draft"
    assert await _tidied(world, message_id) == [
        ("edit_message", "message.edit", "allowed"),
        ("edit_message", "message.edit", "allowed"),
    ], "audit rows, and so the limits, name the older tool"


async def test_fix_post_finds_a_post_by_link_by_id_alone_or_as_your_latest_in_a_place(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    older = await _post(world, auth, text="older")
    newer = await _post(world, auth, text="newer")
    in_thread = await _post(world, auth, channel_id=_THREAD, text="in the thread")

    await fix_post_impl(
        world.runtime, auth, message=_link(older), text="by link", origin_context_id=origin
    )
    await fix_post_impl(
        world.runtime, auth, message=in_thread, text="by id", origin_context_id=origin
    )
    latest = await fix_post_impl(
        world.runtime, auth, place=_CHANNEL, text="latest", origin_context_id=origin
    )

    assert fake.messages[older]["content"] == "by link"
    assert fake.messages[in_thread]["content"] == "by id", "an id alone is found in its thread"
    assert latest.message_id == newer and fake.messages[newer]["content"] == "latest"
    with pytest.raises(ToolError, match="no post there"):
        await fix_post_impl(
            world.runtime, auth, place="999999999999999999", text="x", origin_context_id=origin
        )
    with pytest.raises(ToolError, match="No post of yours has that id"):
        await fix_post_impl(
            world.runtime, auth, message="123456789", text="x", origin_context_id=origin
        )


async def test_fix_post_and_edit_message_give_the_same_result_and_rows(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    by_old, by_new = await _post(world, auth), await _post(world, auth)

    old = await _edit_message_impl(
        world.runtime,
        auth,
        channel_id=_CHANNEL,
        message_id=by_old,
        content="same text",
        origin_context_id=origin,
    )
    new = await fix_post_impl(
        world.runtime, auth, message=by_new, text="same text", origin_context_id=origin
    )

    assert (new.platform, new.channel_id, new.action) == (old.platform, old.channel_id, "edited")
    assert fake.messages[by_old]["content"] == fake.messages[by_new]["content"]
    assert await _tidied(world, by_old) == await _tidied(world, by_new)
    async with committing_sessionmaker() as s:
        rows = [
            await get_post(
                s, tenant_id=world.tenant_id, platform="discord", channel_id=_CHANNEL, message_id=m
            )
            for m in (by_old, by_new)
        ]
    assert rows[0] is not None and rows[1] is not None
    assert rows[0].content_hmac == rows[1].content_hmac, "both record the same new text"


async def test_fix_post_reaches_every_edit_guard(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker, escalation_channel_id=_THREAD)
    auth, origin = await world.turn()
    other_auth, _ = await world.turn(agent=_OTHER_AGENT)
    human = fake.add(_CHANNEL, author_id=_CALLER, bot=False, content="a person wrote this")
    others = await _post(world, other_auth)
    escalated = await _post(world, auth, channel_id=_THREAD)
    own = await _post(world, auth)

    async def fix(message_id: str, channel: str = _CHANNEL) -> None:
        await fix_post_impl(
            world.runtime,
            auth,
            message=_link(message_id, channel),
            text="x",
            origin_context_id=origin,
        )

    with pytest.raises(ToolError, match="not posted by you"):
        await fix(human)
    with pytest.raises(ToolError, match="another agent posted"):
        await fix(others)
    with pytest.raises(ToolError, match="support-escalation channel"):
        await fix(escalated, _THREAD)
    with pytest.raises(ToolError, match="origin_context_id"):
        await fix_post_impl(world.runtime, auth, message=own, text="x")
    await world.set_policy(TenantAccessPolicy(protected_channel_ids=(_CHANNEL,)))
    with pytest.raises(ToolError, match="writers to none"):
        await fix(own)
    await world.set_policy(TenantAccessPolicy())
    # The older tool's per-reply budget is the same budget.
    for i in range(10):
        await _edit_message_impl(
            world.runtime,
            auth,
            channel_id=_CHANNEL,
            message_id=own,
            content=f"draft {i}",
            origin_context_id=origin,
        )
    with pytest.raises(ToolError, match="this reply's tidy limit"):
        await fix(own)
    assert fake.messages[human]["content"] == "a person wrote this"
    assert fake.messages[own]["content"] == "draft 9", "nothing past a guard was changed"


async def test_fix_post_renames_as_rename_thread_does_and_shows_the_old_title(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, _ = await world.turn()
    await _create_thread_impl(
        world.runtime, auth, channel_id=_CHANNEL, name="tidy-thread", content="starter"
    )

    renamed = await fix_post_impl(world.runtime, auth, place=_THREAD, rename="Q3 numbers")

    assert (renamed.action, renamed.old, renamed.new) == ("renamed", "tidy-thread", "Q3 numbers")
    assert fake.thread_name == "Q3 numbers"
    old_tool = await rename_thread_on_platform(
        world.runtime, auth, thread_id=_THREAD, name="Q3 numbers", tool_name="rename_thread"
    )
    assert (old_tool.id, old_tool.parent_id, old_tool.name) == (
        renamed.message_id,
        renamed.channel_id,
        renamed.new,
    ), "the same rename as the older tool"
    # Another person's thread takes Manage Threads, as Discord itself requires.
    fake.thread_owner = _CALLER
    with pytest.raises(ToolError, match="manage_threads"):
        await fix_post_impl(world.runtime, auth, message=_THREAD, rename="not mine")
    fake.everyone_perms = _ALL_PERMS | _MANAGE_THREADS
    await fix_post_impl(world.runtime, auth, message=_THREAD, rename="with the right")
    assert fake.thread_name == "with the right"


async def test_fix_post_archives_and_reopens_through_the_archive_chain(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    await _create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, name="t", content="s")

    archived = await fix_post_impl(
        world.runtime, auth, message=_THREAD, archive=True, origin_context_id=origin
    )
    assert (archived.action, archived.old, archived.new) == ("archived", False, True)
    assert fake.thread_archived
    reopened = await fix_post_impl(
        world.runtime,
        auth,
        place=f"https://discord.com/channels/{_GUILD}/{_THREAD}",
        archive=False,
        origin_context_id=origin,
    )
    assert (reopened.action, reopened.old, reopened.new) == ("reopened", True, False)
    assert not fake.thread_archived, "false reopens the thread"
    assert await _tidied(world, _THREAD) == [
        ("archive_thread", "thread.archive", "allowed"),
        ("archive_thread", "thread.archive", "allowed"),
    ], "a reopen is checked, counted and audited as an archive"
    old_tool = await _archive_thread_impl(
        world.runtime, auth, thread_id=_THREAD, origin_context_id=origin
    )
    assert (old_tool.action, old_tool.message_id) == ("archived", archived.message_id)


async def test_a_reopen_cannot_undo_an_archive_asked_for_earlier_in_this_reply(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    await _turns._auto_thread(world, opener=_CALLER)
    auth, origin = await world.turn(thread=_THREAD)
    scheduled = await fix_post_impl(
        world.runtime, auth, message=_THREAD, archive=True, origin_context_id=origin
    )
    assert scheduled.action == "archive_scheduled"

    with pytest.raises(ToolError, match="archived when your reply ends"):
        await fix_post_impl(
            world.runtime, auth, message=_THREAD, archive=False, origin_context_id=origin
        )


@pytest.mark.parametrize(
    "change",
    [
        {},
        {"text": "a", "rename": "b"},
        {"text": "a", "archive": True},
        {"rename": "b", "archive": False},
    ],
)
async def test_fix_post_takes_exactly_one_change(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any, change: dict[str, Any]
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)

    with pytest.raises(ToolError, match="exactly one"):
        await fix_post_impl(
            world.runtime, auth, message=message_id, origin_context_id=origin, **change
        )
    assert fake.messages[message_id]["content"].endswith("first draft"), "nothing changed"
    assert await _tidied(world, message_id) == []


# --- delete_post: the card -----------------------------------------------------------


def _carded(auth: Any) -> Any:
    """A provider turn's one call that its person approved on the card."""
    return dataclasses.replace(auth, no_confirmation_surface=True, confirmed_call_id=uuid.uuid4())


async def _delete(world: Any, auth: Any, message: str, origin: str | None) -> Any:
    token = host_confirmed_call.set(auth.confirmed_call_id)
    try:
        return await delete_post_impl(
            world.runtime, auth, message=message, origin_context_id=origin
        )
    finally:
        host_confirmed_call.reset(token)


async def test_delete_post_deletes_nothing_on_a_call_that_never_paused_for_the_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)

    for caller in (auth, dataclasses.replace(auth, no_confirmation_surface=True)):
        with capture_decision() as decision, pytest.raises(ToolError, match="approval card"):
            await _delete(world, caller, message_id, origin)
        assert decision.reason == "delete_no_card"
    assert message_id in fake.messages, "a direct or proxied call without the card deletes nothing"
    assert await _tidied(world, message_id) == [], "nothing was even attempted"

    await _delete(world, _carded(auth), message_id, origin)
    assert message_id not in fake.messages, "the call the person approved deletes"
    assert await _tidied(world, message_id) == [("delete_message", "message.delete", "allowed")]


async def test_delete_post_asks_the_conversation_about_delete_post_by_name(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)
    asked: list[str] = []

    async def gap(_runtime: Any, _auth: Any, _origin: Any, *, tool_name: str) -> str | None:
        asked.append(tool_name)
        return None  # this conversation holds `delete_post` until the person approves

    monkeypatch.setattr(own_tidy, "session_card_gap", gap)
    await _delete(world, auth, message_id, origin)

    assert asked == ["delete_post"] and message_id not in fake.messages


@pytest.mark.parametrize("run", ["routine_id", "workflow_run_id"])
async def test_delete_post_is_refused_in_a_routine_or_workflow_run_even_with_a_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any, run: str
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)
    unattended = dataclasses.replace(_carded(auth), **{run: uuid.uuid4()})

    with pytest.raises(ToolError, match="approval card"):
        await _delete(world, unattended, message_id, origin)
    assert message_id in fake.messages, "nobody attends the run, so nothing is deleted"


# --- delete_post: which older delete runs --------------------------------------------


async def test_delete_post_deletes_a_post_a_reply_or_your_messages_in_a_thread_as_the_older_tools(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = _carded(auth)
    post, twin = await _post(world, auth), await _post(world, auth)
    await _create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, name="t", content="s")
    [reply] = await _reply(world, fake, "answer")
    [reply_twin] = await _reply(world, fake, "answer")

    by_post = await _delete(world, carded, _link(post), origin)
    by_old = await _delete_message_impl(
        world.runtime, auth, channel_id=_CHANNEL, message_id=twin, origin_context_id=origin
    )
    assert by_post.model_dump() | {"message_id": twin} == by_old.model_dump()
    assert await _tidied(world, post) == await _tidied(world, twin)

    by_reply = await _delete(world, carded, reply, origin)
    old_reply = await _delete_reply_impl(
        world.runtime, auth, channel_id=_CHANNEL, message_id=reply_twin, origin_context_id=origin
    )
    assert by_reply.model_dump() | {"message_id": reply_twin} == old_reply.model_dump()
    assert await _tidied(world, reply) == [("delete_reply", "message.delete", "allowed")]

    by_thread = await _delete(world, carded, _THREAD, origin)
    assert (by_thread.action, by_thread.messages_deleted) == ("deleted", 1)
    assert not fake.thread_deleted, "on Discord the thread itself stays"
    threaded = [r.outcome for r in await world.audit() if r.tool_name == "delete_thread"]
    assert threaded == ["allowed"], "its one message went through the thread delete"


async def test_delete_post_checks_the_capability_of_the_part_it_resolves_to(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    post = await _post(world, auth)
    await _create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, name="t", content="s")
    checked: list[str] = []

    async def refusal(_runtime: Any, _auth: Any, tool: str, _origin: Any) -> str | None:
        checked.append(tool)
        return "Thread deletes are off here." if tool == "delete_thread" else None

    monkeypatch.setattr(own_tidy, "capability_refusal", refusal)
    with pytest.raises(ToolError, match="Thread deletes are off"):
        await _delete(world, _carded(auth), _THREAD, origin)
    await _delete(world, _carded(auth), post, origin)

    assert checked == ["delete_thread", "delete_message"]
    assert post not in fake.messages


async def _reply(world: Any, fake: Any, *roles: str | None) -> list[str]:
    """One finished reply in the channel: a message per role, recorded as the chat
    recorders record a turn's posts (`None`: a post recorded before roles were kept)."""
    messages = [fake.add(_CHANNEL, content="" if role == "status" else "text") for role in roles]
    intent = await _turns._intent(world, running=False, message_id=messages[0])
    for message_id, role in zip(messages, roles, strict=True):
        await record_turn_post(
            world.sessionmaker,
            tenant_id=world.tenant_id,
            platform="discord",
            ma_agent_id=_base._AGENT,
            channel_id=_CHANNEL,
            message_id=message_id,
            requester_platform_user_id=_CALLER,
            source="turn",
            turn_card_intent_id=intent,
            role=role,  # pyright: ignore[reportArgumentType]
        )
    return messages


async def test_delete_post_takes_a_whole_reply_only_by_its_answer_and_never_by_a_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = _carded(auth)
    card, notice, answer, more = await _reply(world, fake, "status", "notice", "answer", "answer")
    old_card, old_answer = await _reply(world, fake, None, None)

    by_card = await _delete(world, carded, card, origin)
    assert by_card.messages_deleted == 1 and card not in fake.messages
    assert {notice, answer, more} <= fake.messages.keys(), "a card goes alone"
    by_old_card = await _delete(world, carded, old_card, origin)
    assert by_old_card.messages_deleted == 1 and old_answer in fake.messages, (
        "a post recorded before roles were kept goes alone, never with its answer"
    )
    by_answer = await _delete(world, carded, more, origin)
    assert by_answer.messages_deleted == 3, "an answer's message takes the rest of its reply"
    assert not {notice, answer, more} & fake.messages.keys()
    assert await _tidied(world, card) == [("delete_message", "message.delete", "allowed")]
    assert await _tidied(world, old_card) == [("delete_message", "message.delete", "allowed")]
    assert await _tidied(world, more) == [("delete_reply", "message.delete", "allowed")]


async def test_a_link_or_place_is_binding_and_never_reaches_a_post_elsewhere(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    carded = _carded(auth)
    post = await _post(world, auth)
    elsewhere = _link(post, _base._OTHER_CHANNEL)

    with pytest.raises(ToolError, match="not posted by you"):
        await _delete(world, carded, elsewhere, origin)
    with pytest.raises(ToolError, match="not posted by you"):
        await fix_post_impl(
            world.runtime, auth, message=elsewhere, text="x", origin_context_id=origin
        )
    with pytest.raises(ToolError, match="not posted by you"):
        await fix_post_impl(
            world.runtime,
            auth,
            message=post,
            place=_base._OTHER_CHANNEL,
            text="x",
            origin_context_id=origin,
        )
    assert fake.messages[post]["content"].endswith("first draft"), "the post is untouched"
    # The one exception: a thread's own link names it as its channel, kept under its parent.
    await _create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, name="t", content="s")
    thread_link = f"https://discord.com/channels/{_GUILD}/{_THREAD}"
    by_thread = await _delete(world, carded, thread_link, origin)
    assert by_thread.messages_deleted == 1 and not fake.thread_deleted


async def test_an_id_alone_that_names_posts_in_two_places_is_refused(
    committing_sessionmaker: async_sessionmaker[AsyncSession], fake: Any
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    post = await _post(world, auth)
    async with committing_sessionmaker.begin() as session:
        await record_post(
            session,
            tenant_id=world.tenant_id,
            platform="discord",
            channel_id=_base._OTHER_CHANNEL,
            message_id=post,
            agent_id=auth.chat_agent_id,
        )

    with pytest.raises(ToolError, match="more than one place"):
        await _delete(world, _carded(auth), post, origin)
    assert post in fake.messages


async def test_fix_post_reports_the_text_it_sent_with_an_opted_out_person_named_not_pinged(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    message_id = await _post(world, auth)

    async def opted_out(_sessions: Any, **kwargs: Any) -> frozenset[str]:
        return frozenset({"555"}) & kwargs["user_ids"]

    async def names(_sessions: Any, **kwargs: Any) -> dict[str, str]:
        return {"555": "Ada"} if "555" in kwargs["user_ids"] else {}

    monkeypatch.setattr(outbound, "tag_opt_outs", opted_out)
    monkeypatch.setattr(outbound, "opt_out_names", names)
    fixed = await fix_post_impl(
        world.runtime, auth, message=message_id, text="thanks <@555>", origin_context_id=origin
    )

    assert fixed.new == fake.messages[message_id]["content"], "the answer shows what was sent"
    assert "<@555>" not in str(fixed.new) and "Ada" in str(fixed.new)


async def test_in_takes_a_place_by_name_through_the_resolver_post_uses(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = await _world(committing_sessionmaker)
    auth, origin = await world.turn()
    fake.thread_name = "plans"
    await _create_thread_impl(world.runtime, auth, channel_id=_CHANNEL, name="plans", content="s")
    latest = await _post(world, auth, text="latest")

    async def listed(*_args: object) -> list[ChannelRow]:
        rows = [(_CHANNEL, "general"), ("777", "dup"), ("778", "dup")]
        return [ChannelRow(id=i, name=n, type="text") for i, n in rows]

    async def visible(*_args: object) -> list[ThreadRow]:
        return [
            ThreadRow(
                id=_THREAD,
                name="plans",
                parent_id=_CHANNEL,
                archived=False,
                message_count=1,
                last_activity="t",
            )
        ]

    async def policy(*_args: object) -> object:
        return object()

    monkeypatch.setattr(channels_module, "_list_channels_impl", listed)
    monkeypatch.setattr(channels_module, "_list_visible_threads_impl", visible)
    monkeypatch.setattr(channels_module, "_read_policy", policy)

    by_name = await fix_post_impl(
        world.runtime, auth, place="general", text="by name", origin_context_id=origin
    )
    assert by_name.message_id == latest and fake.messages[latest]["content"] == "by name"
    renamed = await fix_post_impl(world.runtime, auth, place="#plans", rename="Q4 plans")
    assert renamed.old == "plans" and fake.thread_name == "Q4 plans"
    with pytest.raises(ToolError, match="More than one channel or thread"):
        await fix_post_impl(world.runtime, auth, place="dup", text="x", origin_context_id=origin)
    with pytest.raises(ToolError, match="No channel or thread here"):
        await fix_post_impl(
            world.runtime, auth, place="nowhere", text="x", origin_context_id=origin
        )
    assert fake.messages[latest]["content"] == "by name", "a refused name changes nothing"
