"""Workflow cards and `/workflows` in chat: every platform has them; the gaps are recorded.

Each gap below names why it exists and is asserted, so closing one fails this test until
its line goes:

- Teams cannot run a confirmation card: an invoke carries no card text to read the shown
  inputs back from, so Run there answers that the workflow changed.
- Teams answers on the pressed card: a Test run, a run form or a run card replaces it.
- A draft card is not refreshed in place: each check posts a new card, and an older card's
  Test run and Publish are refused once the draft moves on.
- A Discord run form holds 5 fields (Discord's modal limit), Slack and Teams 10; more
  fields send the person to the web app.
- Publishing from chat records no note.
- A titled post finds its Discord thread by name too (adopting one a routine made); Slack
  and Teams threads are found by record only, as they are a titled post and its replies.
- A `role:` mention is named, never pinged (role and group pings stay off); Teams names
  no role at all, and a Teams post carries no link back to it.
- A publish request card reaches an admin by private message: on Teams only one found in
  a team Daimon is installed in.
- An ask posted into a thread the run did not open takes only replies to it. Slack and
  Teams messages carry no reply reference, so there it is answered by its buttons only.
- The reminder of an ask, and of an approval card, is deleted once it is settled on Discord
  and Slack. Daimon's Teams sender can only post and edit, so a reminder stays there.
- A workflow's direct message names its server on Discord only, where one bot's messages from
  every server share one conversation. A Slack or Teams app talks for one workspace.
"""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from daimon.adapters.discord import tool_confirmation as discord_approvals
from daimon.adapters.discord import workflow_cards as discord_cards
from daimon.adapters.discord import workflow_delivery as discord_posts
from daimon.adapters.discord.commands.workflows import WorkflowsCog
from daimon.adapters.slack import tool_confirmation as slack_approvals
from daimon.adapters.slack import workflow_asks as slack_asks
from daimon.adapters.slack import workflow_cards as slack_cards
from daimon.adapters.slack import workflow_delivery as slack_posts
from daimon.adapters.teams import tool_confirmation as teams_approvals
from daimon.adapters.teams import workflow_asks as teams_asks
from daimon.adapters.teams import workflow_cards as teams_cards
from daimon.adapters.teams import workflow_delivery as teams_posts
from daimon.adapters.teams.lifecycle import TeamsSender
from daimon.core.outbound.mentions import Platform
from daimon.core.platform_words import WORDS
from daimon.core.stores.workflow_deliveries import claim_deliveries, queue_delivery
from daimon.core.workflows import chat_cards
from daimon.core.workflows import delivery as workflow_delivery
from daimon.testing.workflows import make_world
from sqlalchemy.ext.asyncio import AsyncSession

ROOT = Path(__file__).resolve().parents[2]


def test_every_chat_platform_has_the_workflows_panel() -> None:
    for words in WORDS.values():
        assert "workflows" in words.commands, words.platform
    names = [c.name for c in WorkflowsCog(object()).walk_app_commands()]  # type: ignore[arg-type]
    assert names == ["workflows"], "Discord registers /workflows"
    slack = (ROOT / "packages/adapters/slack/daimon/adapters/slack/app.py").read_text()
    assert 'cmd == "/workflows"' in slack, "Slack dispatches /workflows"
    teams = (ROOT / "packages/adapters/teams/daimon/adapters/teams/http_service.py").read_text()
    assert '"workflows": functools.partial(workflow_cards.command' in teams


def test_the_recorded_gaps_still_hold() -> None:
    assert "card_text=" not in inspect.getsource(teams_cards.answer), "Teams reads no card text"
    assert "open_pressed" not in inspect.getsource(teams_cards), "Teams answers in place"
    assert (discord_cards.FORM_LIMIT, slack_cards.FORM_LIMIT, teams_cards.FORM_LIMIT) == (5, 10, 10)
    publish = inspect.getsource(chat_cards._publish)  # pyright: ignore[reportPrivateUsage]
    assert 'source="chat"' in publish and 'wid, "",' in publish, "no note from chat"
    assert chat_cards.STALE, "an older draft card is refused, not refreshed"
    assert "list_teams_installations" in inspect.getsource(teams_cards.card_sender)


def test_every_platform_reads_admin_standing_live_to_decide_a_request() -> None:
    """Approve or Decline on a publish request stores the platform's live admin standing
    first (`Presser.admin`), as each platform's GitHub request review reads it."""
    presses = {
        "discord guild": discord_cards._presser,  # pyright: ignore[reportPrivateUsage]
        "discord dm": discord_cards._dm_presser,  # pyright: ignore[reportPrivateUsage]
        "slack click": slack_cards.handle_workflow_click,
        "slack submit": slack_cards.submit_job,
        "teams": teams_cards.answer,
    }
    for name, press in presses.items():
        source = inspect.getsource(press)
        assert "chat_cards.decides(" in source and "admin=" in source, name
    # Discord's modal submit sends the typed comment through the same press, so both read it.
    submit = inspect.getsource(discord_cards.RunFormModal.on_submit)
    press = inspect.getsource(discord_cards.press_card)
    assert "comment=comment" in submit, "discord modal submit"
    assert "_presser(interaction, custom_id, comment)" in press and "comment)" in press


def test_the_recorded_post_gaps_still_hold() -> None:
    discord, slack, teams = (
        inspect.getsource(m) for m in (discord_posts, slack_posts, teams_posts)
    )
    assert "find=find" in discord and "find=" not in slack + teams, "threads by name: Discord"
    tags = inspect.getsource(workflow_delivery._mention_tags)  # pyright: ignore[reportPrivateUsage]
    assert "<@&" in tags and "<!subteam^" in tags and "roles=False" in discord, "roles named"
    assert '"link": None' in teams, "a Teams post has no link"
    replies = inspect.getsource(slack_asks) + inspect.getsource(teams_asks)
    assert "reply_to=" not in replies, "Slack and Teams replies carry no reply reference"
    assert "reminders_of(" in discord and "reminders_of(" in slack, "a settled ask's reminders go"
    assert "reminders_of(" not in teams, "Teams keeps the reminder"
    assert "-> Unsend" in inspect.getsource(discord_approvals)
    assert "-> Unsend" in inspect.getsource(slack_approvals)
    assert "Unsend" not in inspect.getsource(teams_approvals), "Teams keeps this one too"
    assert not hasattr(TeamsSender, "delete"), "the Teams sender deletes nothing"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_a_direct_message_names_its_server_on_discord_only(
    db_session: AsyncSession, platform: Platform
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    await queue_delivery(
        db_session,
        tenant_id=world.tenant_id,
        workflow_id=world.workflow_id,
        run_id=(await world.run()).id,
        kind="ask",
        target={"kind": "dm", "account_id": str(world.owner)},
        payload={"text": "## Send it?\n\nDraft", "files": [], "workflow": "Coffee order"},
    )
    await db_session.commit()
    [row] = await claim_deliveries(
        db_session, platform="discord", owner="t", now=datetime.now(UTC), lease=timedelta(minutes=1)
    )
    words = (await workflow_delivery.post_text(world.sm, row, platform, server="Acme")).text
    assert ("-# Coffee order in Acme" in words) is (platform == "discord"), words
    assert "Coffee order" in words, "every platform names the workflow"
