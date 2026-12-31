"""What happens to each kind of queued work in a private chat, on each platform.

A Discord or Slack direct message is a conversation of its own (`dm:<uuid>`); a Teams 1:1 chat is
an ordinary thread. A reason nobody runs there would be lost without a word, so a new one
fails here until this table says what becomes of it. The Discord rows run for real in
`packages/adapters/discord/tests/test_own_dm_cards.py`.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Literal, get_args
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.teams.app import TeamsApp
from daimon.core.continuity.private_chats import PRIVATE_REASONS
from daimon.core.stores.domain import ContinuationReason, TaskContinuationRow
from daimon.core.turn.errors import AdmissionDenied

#: `runs`: the conversation's next turn. `own path`: a poller of its own, as a fresh turn whose
#: answer is delivered to the chat. `told`: nothing runs, and the person reads why.
#: `refused`: settled without a word, because the adapter has no full proof of who reads it.
Outcome = Literal["runs", "own path", "told", "refused"]

PLACES = ("Discord DM", "Slack DM", "Teams 1:1 chat")
WAKES: dict[ContinuationReason, tuple[Outcome, Outcome, Outcome]] = {
    "task_handoff": ("runs", "runs", "runs"),
    "private_input_applied": ("runs", "runs", "runs"),
    "timer": ("own path", "runs", "runs"),
    "github_access_ready": ("runs", "runs", "runs"),
    "github_person_continuing": ("runs", "runs", "runs"),
    # A watch made in a Discord DM is stored as a `watch_report`; Slack refuses one in a DM.
    "watch_fired": ("told", "runs", "runs"),
    "job_finished": ("runs", "refused", "refused"),
    "watch_report": ("own path", "own path", "own path"),
    "confirmed_call": ("runs", "runs", "runs"),
}


class Reached(Exception):
    """The adapter went past its refusals and started on the turn."""


def _row(reason: ContinuationReason) -> TaskContinuationRow:
    now = datetime.now(UTC)
    return TaskContinuationRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), platform="teams", parent_channel_id="c",
        thread_id="a:chat", requester_account_id=uuid.uuid4(), requester_external_user_id="u",
        target_ma_agent_id="agent_a", target_name="helper", requested_work="log my hours",
        reason=reason, idempotency_key=uuid.uuid4(), status="claimed", created_at=now,
        available_at=now, skip_reason=None, claimed_at=None, delivered_at=None,
    )  # fmt: skip


def _app() -> Any:
    """An app whose first step into a turn, by any road, says so."""
    reached = MagicMock(side_effect=Reached)
    runtime = SimpleNamespace(sessionmaker=reached)
    watch = AsyncMock()
    teams = SimpleNamespace(tenant_id="t")
    return SimpleNamespace(
        runtime=runtime, _run_turn=reached, _require_watch_owner=watch, _teams=teams
    )


async def _outcome(platform: str, reason: ContinuationReason) -> Outcome:
    app, row = _app(), _row(reason)
    try:
        if platform == "slack":
            await SlackApp._run_continuation_turn_observed(  # pyright: ignore[reportPrivateUsage]
                app, row, "seed", web_client=MagicMock(), tenant_id=row.tenant_id, channel="D1",
                thread_id="dm:chat", team_id="T1",
            )  # fmt: skip
        else:
            await TeamsApp._run_continuation(app, row, "seed", row.tenant_id, None)  # pyright: ignore[reportPrivateUsage]
    except Reached:
        return "runs"
    except AdmissionDenied:
        return "refused"
    raise AssertionError(f"{reason} neither started a turn nor was refused on {platform}")


def test_every_reason_has_an_outcome_in_each_private_chat() -> None:
    assert set(WAKES) == set(get_args(ContinuationReason)), "say what a new reason does here"
    assert WAKES.keys() - {"timer"} == set(PRIVATE_REASONS), (
        "Discord's private dispatcher answers for everything but a timer"
    )


@pytest.mark.parametrize("reason", get_args(ContinuationReason))
async def test_slack_and_teams_do_what_the_table_says(reason: ContinuationReason) -> None:
    for place, platform in ((1, "slack"), (2, "teams")):
        expected = WAKES[reason][place]
        if expected == "own path":
            continue  # its rows are never listed for a thread
        found = await _outcome(platform, reason)
        assert found == expected, f"{reason} in a {PLACES[place]}: {found}, not {expected}"
