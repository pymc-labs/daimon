"""The request's GitHub level is bounded by the connected repository and person."""

from __future__ import annotations

import itertools
from typing import Literal

import pytest
from daimon.core.github_requester_access import Access, person_level


@pytest.mark.parametrize(
    ("cap", "ceiling", "person", "public", "multi", "mode"),
    itertools.product(
        ("read", "write"),
        ("read", "write"),
        ("none", "read", "write"),
        (False, True),
        (False, True),
        ("off", "shadow", "on"),
    ),
)
def test_person_level(
    cap: Access,
    ceiling: Access,
    person: Access,
    public: bool,
    multi: bool,
    mode: Literal["off", "shadow", "on"],
) -> None:
    rank = {"none": 0, "read": 1, "write": 2}
    levels = ("none", "read", "write")
    expected = min(rank[cap], rank[ceiling])
    if mode == "on":
        expected = min(expected, max(rank[person], int(public)))
        if multi and expected == 1:
            expected = 0
    assert person_level(cap, ceiling, person, public, multi, mode) == levels[expected]
