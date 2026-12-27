"""Which apps wait for an approval card's post when it is pressed early, and the one that does not.

Slack, Teams and the web app keep posted cards in `PostedConfirmations`, whose `card()` makes a
press wait for a post still under way. Discord registers a card's live view only after its send
returns (discord.py's `store_view`), and answers through `wait_local_confirmation`. A press
before that finds no view, so the person sees Discord's own failed-interaction notice and the card
stays usable. That is a deliberate difference, not a missed path: this test fails when a fourth app
starts to use the shared registry, or when Discord does, so the choice is made again on purpose.

No platform parametrization, no database -- this is a scope check.
"""

from __future__ import annotations

from pathlib import Path

ADAPTERS = Path(__file__).parents[2] / "packages" / "adapters"
WAITS_FOR_THE_POST = {"slack", "teams", "web"}
DOES_NOT = {"discord"}


def _uses(adapter: str, name: str) -> bool:
    return any(name in path.read_text() for path in (ADAPTERS / adapter).rglob("daimon/**/*.py"))


def test_the_apps_that_wait_for_a_posted_card_are_listed() -> None:
    using = {
        adapter.name
        for adapter in ADAPTERS.iterdir()
        if adapter.is_dir() and _uses(adapter.name, "PostedConfirmations[")
    }
    assert using == WAITS_FOR_THE_POST, f"decide the early press for a new app: {using}"


def test_discord_answers_through_its_own_view_and_does_not_wait() -> None:
    for adapter in DOES_NOT:
        assert _uses(adapter, "wait_local_confirmation"), adapter
        assert not _uses(adapter, "PostedConfirmations["), adapter
