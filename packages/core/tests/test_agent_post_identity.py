"""Rules shared by the Discord bot and MCP process."""

import uuid

from daimon.core._models import ThreadSession
from daimon.core.agent_post_identity import (
    discord_username,
    fallback_name_prefix,
    is_our_discord_webhook,
    select_discord_webhook_id,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_posts import get_post, post_owner, record_post
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


def test_discord_username_removes_reserved_words_and_fences() -> None:
    name = discord_username("  Clyde Discord ``` Helper  ")
    assert name == "Helper"
    assert len(discord_username("x" * 100)) == 80
    assert discord_username("discord") == "Agent"


def test_fallback_prefix_is_one_subtext_line_above_the_chunk() -> None:
    assert fallback_name_prefix("Research", "First answer") == "-# Research\nFirst answer"
    assert fallback_name_prefix("Research", "") == "-# Research\n"


def test_fallback_prefix_escapes_markdown_mentions_and_backticks() -> None:
    assert fallback_name_prefix("A* @everyone", "x") == "-# A\\* @\u200beveryone\nx"
    assert fallback_name_prefix("ag_acme `x` ||y||", "x") == "-# ag\\_acme \\`x\\` \\|\\|y\\|\\|\nx"
    assert fallback_name_prefix("back\\slash ~~s~~", "x") == "-# back\\\\slash \\~\\~s\\~\\~\nx"


def test_fallback_prefix_keeps_the_name_on_one_line() -> None:
    assert fallback_name_prefix("two\nlines", "x") == "-# two lines\nx"


def test_webhook_must_match_application_and_channel() -> None:
    match = dict(our_application_id=10, target_channel_id=20)
    assert is_our_discord_webhook(application_id=10, channel_id=20, **match)
    assert not is_our_discord_webhook(application_id=11, channel_id=20, **match)
    assert not is_our_discord_webhook(application_id=10, channel_id=21, **match)


def test_thread_webhook_selection_is_stable_over_sorted_ids() -> None:
    assert select_discord_webhook_id([33, 31, 32], 4) == 32
    assert select_discord_webhook_id([33, 31], 4) == 31
    assert select_discord_webhook_id([], 4) is None


def test_a_long_escaped_name_keeps_a_full_chunk_inside_discords_limit() -> None:
    labelled = fallback_name_prefix("_" * 80, "x" * 1900)
    label = labelled.split("\n", 1)[0]
    assert len(labelled) <= 2000
    assert label.startswith("-# \\_") and label.endswith("\u2026")
    assert not label[:-1].endswith("\\") or label[:-1].endswith("\\\\")


async def test_feedback_owner_is_the_post_even_after_another_agent_replies(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="person-a"
    )
    agent_a = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-a")
    agent_b = uuid.uuid4()
    db_session.add(
        ThreadSession(
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=principal.account_id,
            ma_session_id="session-a",
            ma_agent_id="agent-a",
        )
    )
    await record_post(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="thread",
        message_id="post-a",
        agent_id=agent_a,
        requester_platform_user_id="person-a",
    )
    post = await get_post(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="thread",
        message_id="post-a",
    )
    assert post is not None
    owner = await post_owner(db_session, post=post, thread_id="thread")
    assert owner.agent_id == agent_a
    assert owner.session_id == "session-a"
    await record_post(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="thread",
        message_id="post-b",
        agent_id=agent_b,
    )
    tool_post = await get_post(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="thread",
        message_id="post-b",
    )
    assert (await post_owner(db_session, post=tool_post, thread_id="thread")).session_id is None
    assert (await post_owner(db_session, post=post, thread_id="thread")).agent_id == agent_a
    assert (await post_owner(db_session, post=None, thread_id="thread")).agent_id is None
