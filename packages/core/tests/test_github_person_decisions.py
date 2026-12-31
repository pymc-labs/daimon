"""The request table chooses one outcome from the facts held at decision time."""

from __future__ import annotations

from itertools import product

from daimon.core.github_person_decisions import decide_request
from daimon.core.github_requester_access import person_level


def test_request_decision_grid() -> None:
    for state, has_repo, limit, ceiling, own in product(
        ("no_tie", "broken_sign_in", "unsettled", "settled"),
        (False, True),
        ("read", "write"),
        ("read", "write"),
        (None, "none", "read", "write"),
    ):
        actual = decide_request(
            person=state,
            agent_has_repo=has_repo,
            workspace_limit=limit,
            grant_ceiling=ceiling,
            own_level=own,
        )
        if state != "settled" or own is None and has_repo:
            expected = "person_wait"
        elif not has_repo:
            expected = "admin_wait"
        elif own != "write":
            expected = "refused"
        elif limit == "read":
            expected = "limit"
        elif ceiling == "read":
            expected = "admin_wait"
        else:
            expected = "ready"
        assert actual == expected, (state, has_repo, limit, ceiling, own)
        if state == "settled" and has_repo and own is not None:
            assert (actual == "ready") == (
                person_level(limit, ceiling, own, False, False, "on") == "write"
            )
