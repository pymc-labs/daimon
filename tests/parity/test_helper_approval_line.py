"""An approval a helper's tool call raised says which helper asked, on all four apps, before and
after the answer. An approval nobody delegated reads and serialises as it always did."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.discord.provider_actions import ProviderActionView
from daimon.adapters.discord.tool_confirmation import build_confirmation_view
from daimon.adapters.slack.provider_actions import action_blocks
from daimon.adapters.teams.provider_actions import provider_action_card
from daimon.adapters.teams.tool_confirmation import confirmation_adaptive_card
from daimon.adapters.web.cards import WebCards
from daimon.core.authz import Subject
from daimon.core.confirmation import AskedBy, ConfirmationPrompt, asked_by_line
from daimon.core.posted_controls.confirmation import (
    ConfirmationCardState,
    build_confirmation_blocks,
    build_confirmation_card,
    confirmation_card_text,
)
from daimon.core.turn.provider_actions import (
    BrowserOriginAccess,
    NativeActionResponse,
    ProviderActionContext,
    ProviderActionPrompt,
    ProviderActionRequester,
)

HELPER = AskedBy(name="Data agent", title="Check the sums")
LINE = "Asked by a helper, Data agent: Check the sums"
NOW = datetime(2026, 10, 10, tzinfo=UTC)


def _prompt(asked_by: AskedBy | None) -> ConfirmationPrompt:
    return ConfirmationPrompt(
        title="Add the row?",
        consequence="It changes the sheet.",
        requester_platform_user_id="111",
        expires_at=NOW + timedelta(minutes=5),
        asked_by=asked_by,
    )


@pytest.mark.parametrize(
    ("helper", "line"),
    [
        (
            AskedBy(name="Data agent", title="Check the sums"),
            "Asked by a helper, Data agent: Check the sums",
        ),
        (AskedBy(title="Check the sums"), "Asked by a helper: Check the sums"),
        (AskedBy(name="Copy 2"), "Asked by a helper, Copy 2"),
        (None, None),
    ],
)
def test_the_approval_line_words_a_helper_as_its_progress_line_does(
    helper: AskedBy | None, line: str | None
) -> None:
    assert asked_by_line(helper) == line


def _card(prompt: ConfirmationPrompt, state: ConfirmationCardState) -> Any:
    if state == "pending":
        return build_confirmation_card(prompt, state=state, token="tok_abcdefgh")
    return build_confirmation_card(prompt, state=state)


_CARDS: dict[str, Callable[[ConfirmationPrompt, ConfirmationCardState], object]] = {
    "discord": lambda p, s: build_confirmation_view(_card(p, s), p).to_components(),
    "slack": lambda p, s: build_confirmation_blocks(_card(p, s), prompt=p),
    "teams": lambda p, s: confirmation_adaptive_card(_card(p, s), p).model_dump(mode="json"),
}


async def _web(prompt: ConfirmationPrompt) -> object:
    shown: list[Any] = []

    async def end_segment(card: object) -> None:
        shown.append(card)
        raise _Shown

    reply = SimpleNamespace(finished=False, end_segment=end_segment)
    ask = WebCards(cast(Any, None)).hook(
        thread_id=uuid.uuid4(), lifecycle=lambda: reply, subject=Subject()
    )
    with pytest.raises(_Shown):
        await ask(prompt)
    return shown[0].model_dump(mode="json")


class _Shown(Exception):
    """Stops the web turn once its card is up."""


@pytest.mark.parametrize("state", ["pending", "approved", "denied"])
@pytest.mark.parametrize("app", ["discord", "slack", "teams"])
def test_a_helpers_approval_names_the_helper_in_every_state_and_others_do_not(
    app: str, state: ConfirmationCardState
) -> None:
    asked = json.dumps(_CARDS[app](_prompt(HELPER), state), default=str)
    plain = json.dumps(_CARDS[app](_prompt(None), state), default=str)

    assert LINE in asked, f"{app} {state} card names the helper"
    assert "Asked by" not in plain, f"{app} {state} card of an agent's own call is as before"


async def test_a_helpers_approval_on_the_web_names_the_helper_and_others_stay_as_they_were() -> (
    None
):
    asked, plain = await _web(_prompt(HELPER)), await _web(_prompt(None))

    assert asked["note"] == LINE, "the web card carries the line"
    assert "note" not in plain, "an agent's own card serialises as before"
    assert "asked_by" not in _prompt(None).model_dump(), "and so does its prompt"


def test_the_fallback_text_of_a_helpers_approval_names_the_helper() -> None:
    said = confirmation_card_text(_card(_prompt(HELPER), "pending"))

    assert LINE in said.splitlines(), "one fact a line"


def native_action(choice: str) -> NativeActionResponse:
    # An opaque provider-owned body: no card reads it.
    return NativeActionResponse.from_payload({"native_fixture_choice": choice})


def _action(asked_by: AskedBy | None) -> ProviderActionPrompt:
    requester = ProviderActionRequester("slack", "thread", "U1")
    context = ProviderActionContext(
        cast(Any, None), cast(Any, None), "root", requester, NOW + timedelta(minutes=10)
    )
    surface = BrowserOriginAccess(
        "https://example.org", native_action("a"), native_action("d"), native_action("c")
    )
    return ProviderActionPrompt(cast(Any, None), context, surface, asked_by=asked_by)


@pytest.mark.parametrize("status", [None, "Approved"])
async def test_a_helpers_browser_approval_names_the_helper_on_every_app(status: str | None) -> None:
    token = "tok_abcdefgh" if status is None else None
    shown = {
        "slack": lambda p: action_blocks(p, token=token, status=status),
        "teams": lambda p: provider_action_card(p, token=token, status=status).model_dump(
            mode="json"
        ),
        "discord": lambda p: ProviderActionView(
            p,
            channel_id=1,
            answer=None if status else _future(),
            status=status,
        ).to_components(),
    }
    for app, show in shown.items():
        assert LINE in json.dumps(show(_action(HELPER)), default=str), app
        assert "Asked by" not in json.dumps(show(_action(None)), default=str), app


def _future() -> Any:
    return asyncio.get_running_loop().create_future()
