"""How a person is named on each chat platform."""

from __future__ import annotations

import pytest
from daimon.core.connections.people import PEOPLE, is_id, written
from daimon.core.stores.domain import CHAT_PLATFORMS

_IDS = {
    "discord": ("123456789012345678", "<@123456789012345678>"),
    "slack": ("U0123ABCD", "<@U0123ABCD>"),
    "teams": ("29:1a2b", None),
}
_NOT_IDS = {
    "discord": ("<@123>", "U0123ABCD", ""),
    "slack": ("<@U0123ABCD>", "123456", "u0123abcd", ""),
    "teams": ("<@U0123ABCD>", "", "Ada"),
}


def test_every_chat_platform_has_a_row() -> None:
    assert set(PEOPLE) == set(CHAT_PLATFORMS)


@pytest.mark.parametrize("platform", CHAT_PLATFORMS)
def test_an_id_is_read_and_a_person_is_written_as_the_platform_shows_them(platform: str) -> None:
    user_id, shown = _IDS[platform]
    if platform != "teams":
        assert is_id(platform, user_id)
    assert written(platform, user_id) == shown
    assert written(platform, None) is None
    assert not any(is_id(platform, bad) for bad in _NOT_IDS[platform])
    assert PEOPLE[platform].ask, "a refusal can say what to give"
