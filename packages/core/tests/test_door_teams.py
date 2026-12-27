"""Which team a private change uses: what counts as an answer, and what the agent is told."""

from __future__ import annotations

import pytest
from daimon.core.door_teams import ConnectedTeams, read_teams, team_refusal

ANSWER = {"tool": "note", "connection": "Notes", "teams": ["Marketing", "Sales"]}


def test_an_answer_is_read_back_exactly():
    assert read_teams(ANSWER, tool="note") == ConnectedTeams(
        "note", "Notes", ("Marketing", "Sales")
    )
    assert read_teams({**ANSWER, "teams": [], "later": 1}, tool="note") == ConnectedTeams(
        "note", "Notes", ()
    )


@pytest.mark.parametrize(
    "changed",
    [
        {"tool": "other"},
        {"tool": None},
        {"connection": ""},
        {"connection": "n" * 201},
        {"teams": None},
        {"teams": "Sales"},
        {"teams": ["Sales", 5]},
        {"teams": [" Sales"]},
        {"teams": ["Sales", "Sales"]},
        {"teams": [str(number) for number in range(201)]},
    ],
)
def test_anything_else_is_no_answer(changed):
    assert read_teams({**ANSWER, **changed}, tool="note") is None


def test_an_answer_that_is_not_an_object_is_no_answer():
    assert read_teams(None, tool="note") is None
    assert read_teams(ANSWER, tool=["note"]) is None


@pytest.mark.parametrize(
    ("teams", "team", "said"),
    [
        (
            None,
            "Sales",
            'Nothing changed yet. Call connected_teams with tool "note" first, then call this '
            "again with team set to one of the names it gives.",
        ),
        (
            (),
            None,
            "Nothing changed. Notes isn't connected for any of this person's teams. They can ask "
            "an admin to connect it.",
        ),
        (
            ("Sales",),
            None,
            'Nothing changed yet. Notes is connected for Sales. Call this again with team "Sales".',
        ),
        (
            ("Finance", "Marketing", "Sales"),
            None,
            "Nothing changed yet. Notes is connected for Finance, Marketing and Sales. Unless the "
            "person already said which, ask them. Then call this again with team set to exactly "
            "that name.",
        ),
        (
            ("Marketing", "Sales"),
            "sales",
            "Nothing changed. Notes isn't connected for the team this names. It is connected for "
            "Marketing and Sales. Ask the person which to use, then call this again with team set "
            "to exactly that name.",
        ),
        (("Sales",), "Sales", None),
    ],
)
def test_what_the_agent_is_told(teams, team, said):
    found = None if teams is None else ConnectedTeams("note", "Notes", teams)
    assert team_refusal(found, tool="note", team=team) == said


def test_a_team_that_is_not_text_is_never_a_match():
    assert team_refusal(ConnectedTeams("note", "Notes", ("5",)), tool="note", team=5) is not None
