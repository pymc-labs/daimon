"""FEAT-085: routine destination, fallback post outbox, and its policy gate."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from unittest.mock import MagicMock

import anthropic
import httpx
import pytest
from anthropic.types.beta.sessions.beta_managed_agents_text_block import (
    BetaManagedAgentsTextBlock,
)
from daimon.core import delivery
from daimon.core import routine_delivery as routine_delivery_module
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_identity import AgentIdentity
from daimon.core.config import Settings, WebSettings
from daimon.core.fire.delivery import claim_still_current
from daimon.core.routine_delivery import (
    DeliveryOutcome,
    DeliveryTarget,
    DirectPost,
    RunText,
    agent_delivered_itself,
    agent_posted_to,
    clear_creator,
    delivery_refusal,
    delivery_target,
    destination_shape_error,
    placement_unknown_is_unsafe,
    poll_deliveries_once,
    render_fallback_dm,
    render_fallback_post,
    render_routine_controls,
    resolve_routine_identity,
    routine_connects,
    split_run_text,
    teams_thread_id,
)
from daimon.core.stores.agent_posts import record_post
from daimon.core.stores.domain import FeatureTarget, RoutineRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import (
    claim_routine_deliveries,
    get_routine,
    record_result,
    set_last_fired_at,
    settle_routine_delivery,
    update_routine,
)
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.web_links import panel_links
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import new_routine
from daimon.testing.factories import make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_NOW = datetime(2026, 9, 28, 12, 0, tzinfo=UTC)

_claim_routine_deliveries = partial(
    claim_routine_deliveries, platform="discord", now=_NOW, lease=timedelta(minutes=2)
)


def _row(**overrides: object) -> RoutineRow:
    base: dict[str, object] = {
        "id": uuid.uuid4(),
        "tenant_id": uuid.uuid4(),
        "created_by_user_id": "U1",
        "agent_id": "ag",
        "agent_name": "daimon",
        "cron_expr": "0 9 * * 1",
        "timezone": "UTC",
        "trigger_message": "go",
        "enabled": True,
        "next_fire_at": None,
        "last_fired_at": None,
        "last_error": None,
        "last_result_tail": "All green.",
        "delivery_payload": "All green.",
        "destination_kind": "channel",
        "destination_id": "C1",
        "created_at": _NOW,
        "updated_at": _NOW,
    }
    base.update(overrides)
    return RoutineRow.model_validate(base)


# --- pure --------------------------------------------------------------------


def test_a_slack_thread_destination_is_channel_and_ts() -> None:
    row = _row(destination_kind="thread", destination_id="C1:1717.5")
    assert delivery_target(row, platform="slack") == DeliveryTarget("C1", "1717.5")
    assert (
        delivery_target(_row(destination_kind="thread", destination_id="C1"), platform="slack")
        is None
    )
    assert delivery_target(row, platform="discord") == DeliveryTarget("C1:1717.5")
    assert (
        delivery_target(_row(destination_kind=None, destination_id=None), platform="slack") is None
    )


def test_a_teams_thread_destination_is_its_channel_and_root() -> None:
    thread = "19:abc@thread.tacv2;messageid=17"
    row = _row(destination_kind="thread", destination_id=thread)
    target = delivery_target(row, platform="teams")
    assert target == DeliveryTarget("19:abc@thread.tacv2", "17"), "the channel is policy-checked"
    assert target is not None and teams_thread_id(target) == thread
    controls = render_routine_controls(row, platform="teams")
    assert f'"thread_id": "{thread}"' in controls, "the agent posts to the thread by its id"
    malformed = _row(destination_kind="thread", destination_id="19:abc@thread.tacv2")
    assert delivery_target(malformed, platform="teams") is None


def test_routine_controls_link_only_its_own_workspace_and_only_with_a_web_app() -> None:
    row = _row()
    web = panel_links(WebSettings(public_url="https://app.example.com"), row.tenant_id, admin=False)  # type: ignore[call-arg]
    assert render_routine_controls(row, platform="discord", web=None) == render_routine_controls(
        row, platform="discord"
    ), "no web app, the same controls as before"
    text = render_routine_controls(row, platform="discord", web=web)
    root = f"https://app.example.com/w/{row.tenant_id}"
    assert f'"url": "{root}"' in text, "the link is the routine's own tenant"
    assert '"pages"' not in text, "a routine reader gets the url only"
    assert "web.pages" not in text, "and no sentence offering pages"
    assert "/admin" not in text, "and no page that needs an admin"
    assert text.count(root) == 1, "the workspace id is spelled once"
    assert "web_url" in text, "the generic sentence is there"


def test_routine_controls_omit_web_links_when_the_channel_is_held() -> None:
    row = _row()
    web = panel_links(WebSettings(public_url="https://app.example.com"), row.tenant_id, admin=False)  # type: ignore[call-arg]
    text = render_routine_controls(row, platform="discord", web=web, held=True)
    assert "app.example.com" not in text, "a shared channel's readers get no web links"
    assert '"web"' not in text, "and no web control at all"


def test_routine_controls_carry_the_knows_daimon_hint_unless_held() -> None:
    row = _row()
    assert "self_knowledge" not in render_routine_controls(row, platform="discord")
    assert '"self_knowledge"' in render_routine_controls(row, platform="discord", knows=True)
    held = render_routine_controls(row, platform="discord", knows=True, held=True)
    assert "self_knowledge" not in held, "a held fire refuses the tools, so no hint"
    isolated = render_routine_controls(row, platform="discord", knows=True, daimon_tools=False)
    assert "self_knowledge" not in isolated, "an isolated agent has no Daimon tools"


def test_private_routine_controls_name_only_available_docs_tools() -> None:
    text = render_routine_controls(_row(private=True), platform="discord", knows=True)
    assert "search_daimon_docs" in text
    assert "search_tools" not in text
    assert "read_daimon_source" not in text


def test_routine_controls_say_only_that_some_connections_may_work() -> None:
    """Nobody asks in a routine, so nothing says that all of a person's connections work."""
    from daimon.core.self_knowledge import CONNECTIONS_OFF_HINT, RUN_CONNECTIONS_HINT

    row = _row()
    for held in (False, True):
        text = render_routine_controls(row, platform="discord", connects="on", held=held)
        assert RUN_CONNECTIONS_HINT in text, "the agent learns that some may work"
    assert "onnection" not in render_routine_controls(row, platform="discord")
    off = render_routine_controls(row, platform="discord", connects="off")
    assert CONNECTIONS_OFF_HINT in off, "off is said, not left for the agent to find out"
    isolated = render_routine_controls(row, platform="discord", connects="on", daimon_tools=False)
    assert "what_can_i_use" in isolated and "call_tool" not in isolated, "by the tools it has"


@pytest.mark.parametrize(
    ("connections", "agent", "expected"),
    [
        ("on", None, "on"),
        ("on", "on", "on"),
        ("on", "off", None),
        (None, "on", "on"),
        ("off", "on", "off"),
    ],
)
async def test_a_routine_mentions_connections_only_where_its_agent_may_use_them(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    connections: str | None,
    agent: str | None,
    expected: str | None,
) -> None:
    """Claim 10: a blocked agent's routine is not told of connections."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        for key, value, target in (
            ("connections", connections, FeatureTarget("workspace")),
            ("agent_connections", agent, FeatureTarget("agent", agent_id="agent_analyst")),
        ):
            if value is not None:
                await set_feature_value(
                    session, tenant_id=tenant.id, target=target, key=key, value=value,
                    set_by=None, surface="cli",
                )  # fmt: skip
    row = _row(tenant_id=tenant.id, agent_id="agent_analyst")
    found = await routine_connects(committing_sessionmaker, make_settings(), row, "discord")
    assert found == expected, "both the workspace and the agent must allow connections"


def test_routine_controls_name_the_destination_and_schedule() -> None:
    text = render_routine_controls(_row(), platform="discord")
    assert text.startswith("<turn_controls>\n{")
    assert '"channel_id": "C1"' in text and '"schedule": "0 9 * * 1"' in text
    assert "posts your full final reply there" in text
    assert "or to a thread under it yourself, daimon posts nothing more there" in text
    assert "post everything meant for it yourself" in text, "a report it wants there too"
    assert text.endswith("</turn_controls>")
    in_thread = render_routine_controls(
        _row(destination_kind="thread", destination_id="555"), platform="discord"
    )
    assert "posts your full final reply there" in in_thread
    assert "thread under it" not in in_thread


@pytest.mark.parametrize(
    ("platform", "setup", "admin"),
    [
        ("discord", "run `/agent-setup`", "Manage Server"),
        ("slack", "run `/agent-setup`", "workspace admin"),
        ("teams", "send `setup` in a 1:1 chat with Daimon", "admin team"),
    ],
)
def test_routine_controls_carry_the_destination_platforms_words(
    platform: str, setup: str, admin: str
) -> None:
    text = render_routine_controls(_row(), platform=platform)
    controls = json.loads(text.split("\n")[1])

    assert controls["words"]["setup"] == setup
    assert admin in controls["words"]["admin"]
    assert "use `words` from these controls" in text
    assert "only place" not in text


def test_routine_controls_for_an_unknown_platform_carry_no_words() -> None:
    text = render_routine_controls(_row(), platform="cli")

    assert '"words"' not in text and "use `words`" not in text


def _post_block(
    channel_id: str,
    *,
    status: str = "complete",
    is_error: bool = False,
    via_call_tool: bool = False,
    server: str = "daimon-mcp",
    tool: str = "send_message",
    batch: list[str] | None = None,
) -> ToolUseBlock:
    arguments: dict[str, object] = {"channel_id": channel_id, "content": "done"}
    if batch is not None:
        arguments["batch"] = [{"channel_id": place, "content": "more"} for place in batch]
    return ToolUseBlock(
        kind="tool_use",
        id="tu",
        type="agent.mcp_tool_use",
        name="call_tool" if via_call_tool else tool,
        input={"name": tool, "arguments": arguments} if via_call_tool else arguments,
        mcp_server_name=server,
        status=status,  # type: ignore[arg-type]
        is_error=is_error,
    )


def test_agent_posted_only_counts_a_successful_post_to_the_destination() -> None:
    row = _row()
    assert agent_posted_to(TurnState(content=[_post_block("C1")]), row)
    assert not agent_posted_to(TurnState(content=[_post_block("C9")]), row)
    assert not agent_posted_to(TurnState(content=[_post_block("C1", is_error=True)]), row)
    assert not agent_posted_to(TurnState(content=[_post_block("C1", status="failed")]), row)
    assert not agent_posted_to(TurnState(content=[_post_block("C1", server="other")]), row)
    assert not agent_posted_to(TurnState(), row)


def test_a_post_through_call_tool_counts() -> None:
    row = _row()
    assert agent_posted_to(TurnState(content=[_post_block("C1", via_call_tool=True)]), row)
    assert not agent_posted_to(
        TurnState(content=[_post_block("C1", via_call_tool=True, is_error=True)]), row
    )


def _new_post_block(
    answer: dict[str, object], *, to: str = "#general", is_error: bool = False
) -> ToolUseBlock:
    """A `post` call: it takes a place by name, so where it landed is in its answer."""
    return ToolUseBlock(
        kind="tool_use",
        id="tu-post",
        type="agent.mcp_tool_use",
        name="post",
        input={"to": to, "text": "done"},
        mcp_server_name="daimon-mcp",
        status="complete",
        is_error=is_error,
        result_content=[BetaManagedAgentsTextBlock(type="text", text=json.dumps(answer))],
    )


def test_a_post_counts_where_its_answer_says_it_landed() -> None:
    row = _row()
    assert agent_posted_to(TurnState(content=[_new_post_block({"place": "C1"})]), row)
    assert not agent_posted_to(TurnState(content=[_new_post_block({"place": "C9"})]), row)
    # A new thread counts as a thread opened under its parent, as `create_thread` does.
    thread = _new_post_block({"place": "C1:1717.1", "parent": "C1"})
    assert agent_posted_to(TurnState(content=[thread]), row)
    # A post that failed, partway or not, counts as `send_message` failing does: not at all.
    failed = _new_post_block({"place": "C1"}, is_error=True)
    assert not agent_posted_to(TurnState(content=[failed]), row)


def test_a_thread_the_agent_opened_under_the_channel_counts() -> None:
    row = _row()
    opened = partial(_post_block, tool="create_thread")
    assert agent_posted_to(TurnState(content=[opened("C1")]), row)
    assert agent_posted_to(TurnState(content=[opened("C1", via_call_tool=True)]), row)
    assert not agent_posted_to(TurnState(content=[opened("C9")]), row), "another channel"
    assert not agent_posted_to(TurnState(content=[opened("C1", is_error=True)]), row)
    assert not agent_posted_to(TurnState(content=[opened("C1", status="failed")]), row)


@pytest.mark.parametrize(
    ("channel", "thread"),
    [
        pytest.param("C1", "C1:1717.5", id="slack"),
        pytest.param(
            "19:abc@thread.tacv2", "19:abc@thread.tacv2;messageid=1700000000000", id="teams"
        ),
    ],
)
def test_a_post_into_a_thread_of_the_channel_counts(channel: str, thread: str) -> None:
    row = _row(destination_id=channel)
    assert agent_posted_to(TurnState(content=[_post_block(thread)]), row)
    assert agent_posted_to(TurnState(content=[_post_block("C9", batch=[thread])]), row)
    other = _row(destination_id=f"{channel}9")
    assert not agent_posted_to(TurnState(content=[_post_block(thread)]), other)


def test_a_batched_post_to_the_destination_counts() -> None:
    assert agent_posted_to(TurnState(content=[_post_block("C9", batch=["C1"])]), _row())
    assert not agent_posted_to(TurnState(content=[_post_block("C9", batch=["C8"])]), _row())


def test_a_thread_destination_is_not_met_by_a_new_thread_in_its_channel() -> None:
    row = _row(destination_kind="thread", destination_id="C1:1717.5")
    opened = _post_block("C1", tool="create_thread")
    assert not agent_posted_to(TurnState(content=[opened]), row)


async def test_a_post_into_a_discord_thread_under_the_channel_counts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A Discord thread has its own id: the agent's recorded post names its parent."""
    row = await _routine(db_session)
    agent = uuid.uuid4()
    for thread, parent in (("777", "123"), ("888", "456")):
        await record_post(
            db_session,
            tenant_id=row.tenant_id,
            platform="discord",
            channel_id=thread,
            message_id=f"m{thread}",
            agent_id=agent,
            parent_channel_id=parent,
        )
    await db_session.commit()
    delivered = partial(agent_delivered_itself, db_session_factory)

    assert await delivered(TurnState(content=[_post_block("777")]), row)
    assert await delivered(TurnState(content=[_post_block("123")]), row)
    assert not await delivered(TurnState(content=[_post_block("888")]), row), "another parent"
    assert not await delivered(TurnState(content=[_post_block("999")]), row), "no record"
    assert not await delivered(TurnState(), row)
    dm = row.model_copy(update={"destination_kind": "dm"})
    assert not await delivered(TurnState(content=[_post_block("777")]), dm)
    thread_row = row.model_copy(update={"destination_kind": "thread"})
    assert not await delivered(TurnState(content=[_post_block("777")]), thread_row)


def test_a_slack_thread_destination_needs_a_post_into_that_thread() -> None:
    row = _row(destination_kind="thread", destination_id="C1:1717.5")
    assert agent_posted_to(TurnState(content=[_post_block("C1:1717.5")]), row)
    assert not agent_posted_to(TurnState(content=[_post_block("C1")]), row), (
        "a top-level post in the channel is not the thread"
    )


@pytest.mark.parametrize("direct_post", ["allowed", "protected", "unverified"])
@pytest.mark.parametrize(
    ("platform", "kind", "destination_id"),
    [
        ("discord", "channel", "1"),
        ("discord", "thread", "1"),
        ("discord", "dm", "1"),
        ("slack", "channel", "C1"),
        ("teams", "channel", "19:abc@thread.tacv2"),
    ],
)
def test_every_destination_says_how_a_quiet_run_ends(
    platform: str, kind: str, destination_id: str, direct_post: DirectPost
) -> None:
    """`test_split_run_text` proves the marker, `test_an_empty_tail_is_not_posted` no text."""
    text = render_routine_controls(
        _row(destination_kind=kind, destination_id=destination_id),
        platform=platform,
        direct_post=direct_post,
    )
    assert "must be one line: NO_POST: and a short reason" in text
    assert "Whatever your instructions ask you to report" in text, "a report is never dropped"
    assert "Never use NO_POST" not in text, "the routine's own instructions decide a blocked run"


@pytest.mark.parametrize(
    ("text", "post", "record"),
    [
        ("Report.\nAll green.", "Report.\nAll green.", "Report.\nAll green."),
        ("NO_POST: no new leads", "", "no new leads"),
        ("  **NO_POST:** no new leads", "", "no new leads"),
        ("`NO_POST: no new leads`", "", "no new leads"),
        ("NO_POST", "", "Nothing to post."),
        ("I read the inbox.\n\nNO_POST: no new leads\n", "", "no new leads"),
        ("NO_POST: no new leads\nI checked twice.", "", "no new leads"),
        ("", "", ""),
        ("The NO_POST: rule changed.", *("The NO_POST: rule changed.",) * 2),
        ("NO_POST handling changed.", *("NO_POST handling changed.",) * 2),
        ("NO_POSTERS: none", *("NO_POSTERS: none",) * 2),
    ],
)
def test_split_run_text(text: str, post: str, record: str) -> None:
    assert split_run_text(text) == RunText(post=post, record=record)


def test_protected_controls_do_not_invite_a_post() -> None:
    text = render_routine_controls(_row(), platform="discord", direct_post="protected")
    assert "do not post there" in text
    assert "posts your full final reply there" not in text
    unverified = render_routine_controls(_row(), platform="discord", direct_post="unverified")
    assert "Do not post to the destination yourself" in unverified
    assert "posts your full final reply there" not in unverified


@pytest.mark.parametrize(
    ("platform", "kind", "destination_id", "ok"),
    [
        ("discord", "channel", "123456", True),
        ("discord", "thread", "123456", True),
        ("discord", "channel", "general", False),
        ("slack", "channel", "C0123ABC", True),
        ("slack", "channel", "C0123ABC:1.2", False),
        ("slack", "thread", "C0123ABC:1717171717.123456", True),
        ("slack", "thread", "C0123ABC", False),
        ("slack", "channel", "#general", False),
        ("teams", "channel", "x", False),
        ("teams", "channel", "19:abc-1@thread.tacv2", True),
        ("teams", "channel", "19:abc@thread.tacv2;messageid=17", False),
        ("teams", "thread", "19:abc@thread.tacv2;messageid=17", True),
        ("teams", "thread", "19:abc@thread.tacv2;messageid=x/../", False),
        ("cli", "channel", "x", False),
    ],
)
def test_destination_shape(platform: str, kind: str, destination_id: str, ok: bool) -> None:
    assert (destination_shape_error(platform, kind, destination_id) is None) is ok


def test_the_fallback_post_carries_the_tail() -> None:
    row = _row(delivery_payload="All [green](/workspace/outputs/report.txt).")
    assert render_fallback_post(row).endswith("\n\nAll green.")


def test_the_fallback_post_names_the_agent_unless_the_post_carries_its_identity() -> None:
    row = _row(agent_name="research", cron_expr="0 17 * * 5", timezone="Europe/London")
    assert render_fallback_post(row) == (
        "Result from research's Friday routine at 17:00 Europe/London:\n\nAll green."
    )
    assert render_fallback_post(row, as_agent=True) == (
        "Result from the Friday routine at 17:00 Europe/London:\n\nAll green."
    ), "the agent's own header says who it is from; the schedule stays"


def test_a_fallback_post_without_the_header_is_the_result_alone() -> None:
    """Off drops the "Result from" line only: the requester line stays, a failure notice is unchanged."""
    row = _row(agent_name="research", cron_expr="0 17 * * 5", timezone="Europe/London")
    assert render_fallback_post(row, header=False) == "All green."
    assert render_fallback_post(row, header=False, as_agent=True) == "All green."
    assert render_fallback_post(row, header=False, platform="discord").endswith(
        "All green.\n-# requested by <@U1>"
    ), "the attribution line is not the header"
    failed = _row(delivery_note="failure_notice")
    assert render_fallback_post(failed, header=False) == render_fallback_post(failed)


def test_the_fallback_texts_name_the_agent_by_its_display_name() -> None:
    row = _row(agent_name="research", cron_expr="0 17 * * 5", timezone="Europe/London")
    assert render_fallback_post(row, agent_name="Ada").startswith(
        "Result from Ada's Friday routine"
    )
    assert render_fallback_dm(row, "destination_unavailable").startswith(
        "Friday routine at 17:00 Europe/London"
    ), "the agent's name is not a greeting"


def test_the_fallback_post_names_a_named_routine() -> None:
    row = _row(name="Weekly digest", agent_name="research")
    assert render_fallback_post(row, agent_name="Ada").startswith(
        'Result from Ada\'s routine "Weekly digest":'
    )
    failed = _row(name="Weekly digest", delivery_note="failure_notice")
    assert 'routine "Weekly digest" failed' in render_fallback_post(failed)


def test_the_fallback_post_keeps_a_schedule_it_cannot_say_exactly_as_cron() -> None:
    row = _row(agent_name="research", cron_expr="*/15 9-17 * * 1-5", timezone="UTC")
    assert render_fallback_post(row) == (
        "Result from research's routine (*/15 9-17 * * 1-5, UTC):\n\nAll green."
    )


@pytest.mark.parametrize(
    ("reason", "why"),
    [
        (
            "destination_unavailable",
            "Your routine couldn't post to its channel. Here's the result.\n\n"
            "Ask the agent to change where it posts.",
        ),
        (
            "creator_cannot_post",
            "Your routine couldn't post: you no longer have permission there. Here's the result.",
        ),
        (
            "protected_channel",
            "Your routine couldn't post: posting is blocked there. Here's the result.",
        ),
        (
            "something_new",
            "Your routine couldn't post to its channel. Here's the result.\n\n"
            "Ask the agent to change where it posts.",
        ),
    ],
)
def test_the_fallback_dm_names_agent_and_schedule_then_why_then_the_result(
    reason: str, why: str
) -> None:
    row = _row(
        agent_name="research",
        cron_expr="0 9 * * *",
        timezone="UTC",
        delivery_payload="All [green](/workspace/outputs/report.txt).",
    )
    assert render_fallback_dm(row, reason, "Acme") == (
        f"Daily routine at 09:00 UTC in Acme\n\n{why}\n\nAll green."
    ), "each line of the DM sits a blank line from the next"
    assert render_fallback_dm(row, reason).startswith("Daily routine at 09:00 UTC\n"), "no server"


def _identity_settings(*, enabled: bool) -> Settings:
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://test:test@localhost/daimon_test"},
            "anthropic": {"api_key": "test"},
            "agent_identity": {"enabled": enabled},
        }
    )


async def test_routine_identity_is_plain_when_identity_is_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_lookup(*args: object, **kwargs: object) -> None:
        raise AssertionError("identity off needs no agent lookup")

    monkeypatch.setattr(routine_delivery_module, "find_agent_by_daimon_tag", no_lookup)
    identity = await resolve_routine_identity(
        MagicMock(),
        MagicMock(),
        _identity_settings(enabled=False),
        row=_row(agent_name="research"),
        platform="slack",
        workspace_id="T1",
        default_agent_name="daimon",
    )
    assert identity == AgentIdentity(name="research", avatar_url=None, builtin=True)


async def test_routine_identity_resolves_the_agents_face_and_waits_for_it(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, object]] = []

    async def lookup(*args: object, **kwargs: object) -> None:
        return None

    async def resolve(session: object, **kwargs: object) -> AgentIdentity:
        calls.append(kwargs)
        return AgentIdentity(name="research", avatar_url="https://app/a.png", builtin=False)

    monkeypatch.setattr(routine_delivery_module, "find_agent_by_daimon_tag", lookup)
    monkeypatch.setattr(routine_delivery_module, "resolve_agent_identity", resolve)
    row = _row(agent_name="research")
    identity = await resolve_routine_identity(
        db_session_factory,
        MagicMock(),
        _identity_settings(enabled=True),
        row=row,
        platform="discord",
        workspace_id="123",
        default_agent_name="daimon",
    )
    assert identity.avatar_url == "https://app/a.png"
    (call,) = calls
    assert call["is_builtin"] is False and call["wait_for_face"] is True
    assert call["tenant_id"] == row.tenant_id


@pytest.mark.parametrize(
    "error",
    [
        anthropic.APIConnectionError(request=httpx.Request("GET", "https://api.test")),
        RuntimeError("unexpected"),
    ],
)
async def test_routine_identity_falls_back_to_plain_when_the_lookup_fails(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    async def failing(*args: object, **kwargs: object) -> None:
        raise error

    monkeypatch.setattr(routine_delivery_module, "find_agent_by_daimon_tag", failing)
    identity = await resolve_routine_identity(
        MagicMock(),
        MagicMock(),
        _identity_settings(enabled=True),
        row=_row(agent_name="research"),
        platform="slack",
        workspace_id="T1",
        default_agent_name="daimon",
    )
    assert identity.builtin, "a failed lookup posts the way it always has"


@pytest.mark.parametrize(
    ("policy", "parent", "category", "creator", "admin", "expected"),
    [
        (TenantAccessPolicy(), None, None, "U1", False, None),
        (
            TenantAccessPolicy(protected_channel_ids=("C1",)),
            None,
            None,
            "U1",
            True,
            "protected_channel",
        ),
        (
            TenantAccessPolicy(protected_channel_ids=("P",)),
            "P",
            None,
            "U1",
            False,
            "protected_channel",
        ),
        (
            TenantAccessPolicy(protected_category_ids=("K",)),
            None,
            "K",
            "U1",
            False,
            "protected_channel",
        ),
        (
            TenantAccessPolicy(invoker_user_ids=("U2",)),
            None,
            None,
            "U1",
            False,
            "invoker_not_allowed",
        ),
        (TenantAccessPolicy(invoker_user_ids=("U2",)), None, None, "U1", True, None),
        (TenantAccessPolicy(), None, None, None, False, "invoker_not_allowed"),
        # Creator before protection: a revoked creator on a protected
        # destination is `invoker_not_allowed`, never `protected_channel`
        # (which a poster may answer with a DM).
        (
            TenantAccessPolicy(protected_channel_ids=("C1",), invoker_user_ids=("U2",)),
            None,
            None,
            "U1",
            False,
            "invoker_not_allowed",
        ),
    ],
)
def test_delivery_refusal(
    policy: TenantAccessPolicy,
    parent: str | None,
    category: str | None,
    creator: str | None,
    admin: bool,
    expected: str | None,
) -> None:
    assert (
        delivery_refusal(
            policy,
            target=DeliveryTarget("C1"),
            creator_platform_user_id=creator,
            creator_is_admin=admin,
            parent_channel_id=parent,
            category_id=category,
        )
        == expected
    )


# --- outbox (real Postgres) ----------------------------------------------------


async def _routine(
    session: AsyncSession, *, platform: str = "discord", destination: bool = True
) -> RoutineRow:
    tenant = await make_tenant(session, platform=platform)  # type: ignore[arg-type]
    return await new_routine(
        session,
        tenant,
        created_by_user_id="U1",
        agent_id="ag",
        trigger_message="go",
        destination_kind="channel" if destination else None,
        destination_id="123" if destination else None,
    )


@pytest.mark.parametrize("fence", ["captured", "private"])
async def test_a_private_flip_without_revision_cannot_record_the_private_result(
    db_session: AsyncSession,
    fence: str,
) -> None:
    row = await _routine(db_session, destination=False)
    await db_session.execute(
        text(
            "UPDATE routines SET destination_kind = 'dm', destination_id = 'U1', private = true WHERE id = :id"
        ),
        {"id": row.id},
    )
    captured = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert captured is not None and captured.private
    await db_session.execute(
        text("UPDATE routines SET private = false WHERE id = :id"), {"id": row.id}
    )
    changed = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert changed is not None and changed.updated_at == captured.updated_at
    await record_result(
        db_session,
        row.id,
        tail="private result",
        error=None,
        delivery="pending",
        expected_row=captured if fence == "captured" else None,
        expected_private=captured if fence == "private" else None,
    )
    after = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert after is not None
    assert after.last_result_tail is None and after.delivery_payload is None


async def test_record_result_without_delivery_leaves_the_outbox_alone(
    db_session: AsyncSession,
) -> None:
    row = await _routine(db_session, destination=False)
    await record_result(db_session, row.id, tail="t", error=None)
    after = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert after is not None and after.delivery_status is None


async def test_a_pending_post_is_claimed_once_and_settled_by_its_owner(
    db_session: AsyncSession,
) -> None:
    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="t", error=None, delivery="pending")

    first = await _claim_routine_deliveries(db_session, owner="a")
    second = await _claim_routine_deliveries(db_session, owner="b")
    assert [r.id for r in first] == [row.id]
    assert second == [], "a claimed post is not handed out twice"
    assert not await settle_routine_delivery(
        db_session, row.id, owner="b", status="delivered", now=_NOW
    ), "only the owner settles"
    assert await settle_routine_delivery(
        db_session, row.id, owner="a", status="delivered", now=_NOW
    )
    after = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert after is not None and after.delivery_status == "delivered"
    assert after.delivered_at == _NOW


@pytest.mark.fresh_schema
async def test_routine_delivery_claim_leaves_the_next_post_pending(
    db_session: AsyncSession,
) -> None:
    async def queue() -> uuid.UUID:
        row = await _routine(db_session)
        await record_result(db_session, row.id, tail="t", error=None, delivery="pending")
        return row.id

    first = await queue()
    await db_session.execute(text("ANALYZE routines, tenants"))
    second = await queue()

    [a] = await _claim_routine_deliveries(db_session, owner="a", limit=1)
    [b] = await _claim_routine_deliveries(db_session, owner="b", limit=1)
    assert {a.id, b.id} == {first, second}


async def test_an_expired_claim_is_never_reposted(db_session: AsyncSession) -> None:
    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="t", error=None, delivery="pending")
    await _claim_routine_deliveries(db_session, owner="a")

    later = _NOW + timedelta(minutes=5)
    again = await _claim_routine_deliveries(db_session, owner="b", now=later)

    assert again == []
    after = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert after is not None
    assert (after.delivery_status, after.delivery_note) == ("skipped", "interrupted")


async def test_claims_are_per_platform(db_session: AsyncSession) -> None:
    row = await _routine(db_session, platform="slack")
    await record_result(db_session, row.id, tail="t", error=None, delivery="pending")
    assert await _claim_routine_deliveries(db_session, owner="a") == []


@pytest.mark.parametrize("claimed", [False, True])
async def test_clearing_the_destination_drops_a_pending_post(
    db_session: AsyncSession, claimed: bool
) -> None:
    row = await _routine(db_session)
    from daimon.core.routine_files import PREFIX, RoutineFile, RoutinePayload

    payload = (
        PREFIX
        + RoutinePayload(
            text="t",
            files=[
                RoutineFile(
                    file_id="file_report", filename="report.csv", mime_type="text/csv", size_bytes=4
                )
            ],
        ).model_dump_json()
    )
    await record_result(
        db_session,
        row.id,
        tail="t",
        error="old diagnostic",
        delivery="pending",
        delivery_payload=payload,
    )
    if claimed:
        claims = await _claim_routine_deliveries(db_session, owner="a")
        assert len(claims) == 1 and claims[0].delivery_status == "claimed"
    await update_routine(
        db_session,
        row.id,
        edited_by=row.created_by_user_id,
        tenant_id=row.tenant_id,
        clear_destination=True,
    )
    after = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert after is not None
    assert after.delivery_payload is None and after.delivery_note is None
    assert after.last_result_tail is None and after.last_error is None
    assert after.delivery_lease_owner is None and after.delivery_lease_expires_at is None
    assert (after.destination_kind, after.destination_id, after.delivery_status) == (
        None,
        None,
        None,
    )


async def test_the_poller_posts_and_settles(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    row = await _routine(db_session)
    second = await _routine(db_session)
    await set_last_fired_at(db_session, row.id, last_fired_at=_NOW)
    await set_last_fired_at(db_session, second.id, last_fired_at=_NOW + timedelta(seconds=1))
    await record_result(db_session, row.id, tail="All green.", error=None, delivery="pending")
    await record_result(db_session, second.id, tail="Next result.", error=None, delivery="pending")
    await db_session.commit()
    posted: list[str] = []
    now = _NOW

    def clock() -> datetime:
        return now

    async def post(claimed: RoutineRow) -> DeliveryOutcome:
        nonlocal now
        async with db_session_factory() as s:
            current = await get_routine(s, claimed.id, tenant_id=claimed.tenant_id)
        assert current is not None
        if not claim_still_current(current, claimed, clock()):
            return DeliveryOutcome(status="skipped", note="interrupted")
        posted.append(render_fallback_post(claimed))
        if len(posted) == 1:
            now += timedelta(minutes=3)
        return DeliveryOutcome(status="delivered")

    count = await poll_deliveries_once(
        db_session_factory, platform="discord", post=post, now=_NOW, clock=clock
    )
    again = await poll_deliveries_once(
        db_session_factory, platform="discord", post=post, now=clock(), clock=clock
    )

    assert len(posted) == 2 and posted[0].endswith("All green.")
    assert posted[1].endswith("Next result.")
    assert (count, again) == (2, 0)
    async with db_session_factory() as s:
        for queued in (row, second):
            after = await get_routine(s, queued.id, tenant_id=queued.tenant_id)
            assert after is not None and after.delivery_status == "delivered"


async def test_a_poster_that_raises_settles_skipped_never_retried(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="t", error=None, delivery="pending")
    await db_session.commit()

    async def post(claimed: RoutineRow) -> DeliveryOutcome:
        raise RuntimeError("chat API down")

    await poll_deliveries_once(db_session_factory, platform="discord", post=post, now=_NOW)

    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=row.tenant_id)
    assert after is not None
    assert (after.delivery_status, after.delivery_note) == ("skipped", "post_failed")


async def test_an_empty_tail_is_not_posted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="  ", error=None, delivery="pending")
    await db_session.commit()

    async def post(claimed: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("an empty result must not be posted")

    await poll_deliveries_once(db_session_factory, platform="discord", post=post, now=_NOW)

    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=row.tenant_id)
    assert after is not None and after.delivery_note == "no_result"


async def test_clear_creator_returns_the_policy_or_why_not(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    import daimon.core.routine_delivery as delivery_mod
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.access_policy import AccessPolicyUnreadable

    resolver = CachedMembershipResolver(AsyncMock(return_value=Membership(is_member=True)))
    row = await _routine(db_session)
    await seed_access_policy(
        db_session,
        tenant_id=row.tenant_id,
        policy=TenantAccessPolicy(protected_category_ids=("CAT",)),
    )
    await db_session.commit()

    assert (
        await clear_creator(db_session_factory, row, platform="discord")
        == "creator_membership_unverified"
    ), "missing membership credentials must not grant delivery under an open invoker policy"

    cleared = await clear_creator(
        db_session_factory, row, platform="discord", membership_resolver=resolver
    )
    assert isinstance(cleared, TenantAccessPolicy)
    assert {c: r.writers for c, r in cleared.category_rules.items()} == {"CAT": "none"}

    await seed_access_policy(
        db_session, tenant_id=row.tenant_id, policy=TenantAccessPolicy(invoker_user_ids=("U9",))
    )
    await db_session.commit()
    assert await clear_creator(
        db_session_factory, row, platform="discord", membership_resolver=resolver
    ) == ("invoker_not_allowed")

    async def unreadable(*args: object, **kwargs: object) -> TenantAccessPolicy:
        raise AccessPolicyUnreadable(tenant_id=row.tenant_id)

    monkeypatch.setattr(delivery_mod, "load_access_policy", unreadable)
    assert await clear_creator(
        db_session_factory, row, platform="discord", membership_resolver=resolver
    ) == ("access_policy_unreadable")


@pytest.mark.parametrize(
    ("member", "roles", "admin", "expected"),
    [
        (True, ("123",), False, "cleared"),
        (True, ("999",), True, "agent_not_allowed"),
        (True, (), False, "agent_not_allowed"),
        (False, (), False, "invoker_not_allowed"),
    ],
)
async def test_a_dm_for_a_role_gated_agent_is_sent_only_for_an_owner_holding_the_role(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    member: bool,
    roles: tuple[str, ...],
    admin: bool,
    expected: str,
) -> None:
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_enabled

    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="1234",
        agent_id="ag",
        trigger_message="go",
        destination_kind="dm",
        destination_id="1234",
        source_provenance_known=True,
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
    )
    await db_session.commit()

    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=member, role_ids=roles, is_admin=admin)

    result = await clear_creator(
        db_session_factory,
        row,
        platform="discord",
        membership_resolver=CachedMembershipResolver(fetch),  # type: ignore[arg-type]
    )
    assert ("cleared" if isinstance(result, TenantAccessPolicy) else result) == expected


@pytest.mark.parametrize(
    ("policy", "platform", "kind", "unsafe"),
    [
        (TenantAccessPolicy(), "discord", "thread", False),
        (TenantAccessPolicy(protected_channel_ids=("P",)), "discord", "thread", True),
        (TenantAccessPolicy(protected_category_ids=("K",)), "discord", "thread", True),
        (TenantAccessPolicy(protected_category_ids=("K",)), "discord", "channel", True),
        (TenantAccessPolicy(protected_channel_ids=("P",)), "discord", "channel", False),
        (TenantAccessPolicy(protected_channel_ids=("P",)), "slack", "thread", False),
    ],
)
def test_placement_unknown_is_unsafe(
    policy: TenantAccessPolicy, platform: str, kind: str, unsafe: bool
) -> None:
    assert placement_unknown_is_unsafe(policy, platform=platform, kind=kind) is unsafe


_BASE = {
    "administrator": False,
    "view_channel": True,
    "send_messages": True,
    "is_thread": False,
    "send_messages_in_threads": True,
    "is_private_thread": False,
    "manage_threads": False,
    "is_thread_member": False,
}


@pytest.mark.parametrize(
    ("overrides", "allowed"),
    [
        ({}, True),
        ({"view_channel": False}, False),
        ({"send_messages": False}, False),
        ({"send_messages": False, "administrator": True}, True),
        ({"is_thread": True}, True),
        ({"is_thread": True, "send_messages_in_threads": False}, False),
        ({"is_thread": True, "send_messages": False}, True),  # threads use in-threads
        ({"is_thread": True, "is_private_thread": True}, False),
        ({"is_thread": True, "is_private_thread": True, "is_thread_member": True}, True),
        ({"is_thread": True, "is_private_thread": True, "manage_threads": True}, True),
    ],
)
def test_discord_creator_may_post(overrides: dict[str, bool], allowed: bool) -> None:
    from daimon.core.routine_delivery import discord_creator_may_post

    assert discord_creator_may_post(**{**_BASE, **overrides}) is allowed


@pytest.mark.parametrize(
    ("is_im_or_mpim", "is_private", "is_guest", "is_member", "allowed"),
    [
        (False, False, False, False, True),
        (False, True, False, False, False),
        (False, True, False, True, True),
        (False, False, True, False, False),
        (False, False, True, True, True),
        (True, False, False, True, False),
    ],
)
def test_slack_creator_may_post(
    is_im_or_mpim: bool, is_private: bool, is_guest: bool, is_member: bool, allowed: bool
) -> None:
    from daimon.core.routine_delivery import slack_creator_may_post

    assert (
        slack_creator_may_post(
            is_im_or_mpim=is_im_or_mpim,
            is_private=is_private,
            is_guest=is_guest,
            is_member=is_member,
        )
        is allowed
    )


@pytest.mark.parametrize("delivery", [None, "pending", "skipped"])
async def test_full_result_is_queued_separately_from_marked_tail(db_session, delivery):
    row = await _routine(db_session)
    result = "HEAD-ONLY\n" + "completeword " * 300 + "LAST COMPLETE PARAGRAPH."
    await record_result(db_session, row.id, tail=result, error=None, delivery=delivery)
    saved = await get_routine(db_session, row.id, tenant_id=row.tenant_id)
    assert saved is not None and saved.last_result_tail is not None
    assert len(saved.last_result_tail) <= 1000
    assert saved.last_result_tail.startswith("… (truncated)\n")
    retained = saved.last_result_tail.split("\n", 1)[1]
    assert result.endswith(retained), "the preview is the actual tail, not the head"
    assert retained.startswith("completeword "), "start the preview at a whole word"
    assert saved.last_result_tail.endswith("LAST COMPLETE PARAGRAPH.")
    assert "HEAD-ONLY" not in saved.last_result_tail
    assert saved.delivery_payload == (result if delivery == "pending" else None)


def test_dm_controls_require_host_delivery_and_never_count_channel_tool_as_delivery() -> None:
    row = _row(destination_kind="dm", destination_id="123", created_by_user_id="123")
    text = render_routine_controls(row, platform="discord")
    assert "Daimon delivers your final reply privately" in text
    assert "Do not call messaging tools" in text
    assert not agent_posted_to(TurnState(content=[_post_block("123")]), row)
    assert delivery_target(row, platform="discord") is None


async def test_delivery_failure_never_logs_signed_upload_url(db_session, db_session_factory):
    from structlog.testing import capture_logs

    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="Report", error=None, delivery="pending")
    await db_session.commit()
    sentinel = "https://upload.invalid/signed?token=secret-sentinel"

    async def post(claimed):
        raise RuntimeError(sentinel)

    with capture_logs() as logs:
        await poll_deliveries_once(db_session_factory, platform="discord", post=post, now=_NOW)
    assert sentinel not in str(logs)
    failures = [entry for entry in logs if entry["event"] == "routine.delivery_failed"]
    assert failures[0]["error_type"] == "RuntimeError"


@pytest.mark.parametrize(
    ("note", "event"),
    [
        ("tenant_archived", "routine.delivery_skipped"),
        ("post_failed", "routine.delivery_failed"),
        ("access_policy_unreadable", "routine.delivery_failed"),
    ],
)
async def test_deliberate_skip_is_not_a_delivery_failure(
    db_session, db_session_factory, note, event
):
    from structlog.testing import capture_logs

    row = await _routine(db_session)
    await record_result(db_session, row.id, tail="Report", error=None, delivery="pending")
    await db_session.commit()

    async def post(claimed):
        return DeliveryOutcome(status="skipped", note=note)

    with capture_logs() as logs:
        await poll_deliveries_once(db_session_factory, platform="discord", post=post, now=_NOW)
    seen = {
        e["event"]
        for e in logs
        if e["event"] in {"routine.delivery_failed", "routine.delivery_skipped"}
    }
    assert seen == {event}


def test_lapsed_role_card_names_the_routine_and_how_to_resume() -> None:
    from types import SimpleNamespace

    from daimon.core.routine_delivery import lapsed_role_card

    row = SimpleNamespace(
        name="Weekly digest", agent_name="helper", cron_expr="0 9 * * 1", timezone="UTC"
    )
    title, todo = lapsed_role_card(row)  # type: ignore[arg-type]
    assert "Weekly digest" in title and "paused" in title
    assert "admin" in todo and "/routines" in todo
    unnamed = SimpleNamespace(name=None, agent_name="helper", cron_expr="0 9 * * 1", timezone="UTC")
    assert "Monday routine at 09:00 UTC" in lapsed_role_card(unnamed)[0]  # type: ignore[arg-type]
    in_server = lapsed_role_card(row, None, "Acme")[0]  # type: ignore[arg-type]
    assert 'Your routine "Weekly digest" in Acme' in in_server, "a DM says which server"


@pytest.mark.parametrize(
    ("roles", "fresh", "gated", "lapsed"),
    [
        ((), True, True, True),
        (("999",), True, True, True),
        (("123",), True, True, False),
        ((), False, True, False),
        ((), True, False, False),
    ],
)
def test_lapsed_role_is_a_fresh_member_missing_a_gated_agents_role(
    roles: tuple[str, ...], fresh: bool, gated: bool, lapsed: bool
) -> None:
    """Admins get no bypass; a stale or missing membership is retried, not paused."""
    from daimon.core.authz import build_subject
    from daimon.core.routine_delivery import lapsed_role

    rules = {"helper": AgentRule(invoker_role_ids=("123",))} if gated else {}
    owner = build_subject(
        is_admin=roles == ("999",),
        platform_user_id="U1",
        role_ids=roles,
        verified_membership=fresh or None,
        membership_fresh=fresh,
    )
    assert lapsed_role(TenantAccessPolicy(agent_rules=rules), ("helper",), owner) is lapsed


@pytest.mark.parametrize(
    ("mode", "roles", "expected"),
    [
        ("on", ("4001",), "cleared"),
        ("on", ("4002",), "owner_outside_team"),
        ("shadow", ("4002",), "cleared"),
        ("off", ("4002",), "cleared"),
    ],
)
async def test_a_dm_result_rechecks_the_owners_standing_in_mode_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    roles: tuple[str, ...],
    expected: str,
) -> None:
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_enabled

    async def read(*_args: object, **_kwargs: object) -> str:
        return mode

    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", read)
    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="1234",
        agent_id="ag",
        trigger_message="go",
        destination_kind="dm",
        destination_id="1234",
        source_provenance_known=True,
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("4001",))
    )
    await db_session.commit()

    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=True, role_ids=roles)

    result = await clear_creator(
        db_session_factory,
        row,
        platform="discord",
        membership_resolver=CachedMembershipResolver(fetch),  # type: ignore[arg-type]
    )
    assert ("cleared" if isinstance(result, TenantAccessPolicy) else result) == expected


def _poller(
    run_cards: Callable[[], Awaitable[int]], should_stop: Callable[[], bool]
) -> asyncio.Task[None]:
    """A poller with no database: each round of posts fails and is logged, and it polls on."""

    async def no_routine(_job: object) -> DeliveryOutcome:
        raise AssertionError("nothing is due")

    return asyncio.create_task(
        delivery.run_poller(
            MagicMock(side_effect=ConnectionError("no database here")),
            platform="discord",
            post=delivery.JobPoster(no_routine, run_cards=run_cards),
            should_stop=should_stop,
            interval_s=0,
        )
    )


@pytest.mark.parametrize("stop", ["asked", "cancelled"])
async def test_a_stopped_poller_waits_for_its_run_cards_to_end(stop: str) -> None:
    """Cancelling alone leaves a query open on a connection that shutdown closes next."""
    started, stopping, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def run_cards() -> int:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            for _ in range(5):  # as a cancelled query takes a moment to let go
                await asyncio.sleep(0)
            ended.set()
        return 0

    poller = _poller(run_cards, stopping.is_set)
    ended_first: list[bool] = []
    poller.add_done_callback(lambda _: ended_first.append(ended.is_set()))
    await started.wait()
    if stop == "asked":
        stopping.set()
    else:
        poller.cancel()
    await asyncio.wait({poller}, timeout=5)
    assert ended_first == [True]
    assert poller.cancelled() == (stop == "cancelled")


async def test_run_cards_that_fail_while_being_stopped_still_end() -> None:
    """An error raised while the cancel is handled replaces it: the loop must not go on."""
    started = asyncio.Event()

    async def run_cards() -> int:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise RuntimeError("the connection broke")

    poller = _poller(run_cards, lambda: False)
    await started.wait()
    poller.cancel()
    done, _ = await asyncio.wait({poller}, timeout=0.5)
    if not done:  # let go of the one that hangs, so that the failure is this assertion
        poller.cancel()
        await asyncio.wait({poller}, timeout=5)
    assert done
