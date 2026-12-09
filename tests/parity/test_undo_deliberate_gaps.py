"""Executable record of one deliberate difference between paths: how a person learns the
result of an Undo on a published notebook that the host has not answered yet. Below it, each
sentence that promises Undo behaviour, mapped to the test that runs it (`UNDO_CLAIMS`).

Discord and Slack have a thread that outlives the call, so the claim keeps where to tell the
person, and when the host answers later the one settlement routine queues one wake there and
the agent says the result (`take_down.settle_and_deliver`). Teams cancels such a wake before it
runs (its follow-up refuses `job_finished`), and the web app, MCP clients and the CLI have no
such place: a wake is addressed by a chat platform, and the web app's notices go to an open
browser and are kept nowhere. Giving them one needs new storage, which is out of scope. So on
those paths the call waits to its deadline (`IN_CALL`) and ends with the unresolved sentence,
whose next step needs no Daimon. Sending again goes on in the background on every path. A
signed-in coding client's case runs end to end in
`test_on_the_real_host_the_scheduler_finishes_an_undo_and_tells_the_chat`.
"""

from __future__ import annotations

import ast
import json
import re
import uuid
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, get_args

import pytest
from daimon.adapters.mcp.tools.notebook import EDITABLE_NOTE, UNDO_NOTE
from daimon.adapters.mcp.tools.own_tool_texts import PUBLISH_TEXT
from daimon.adapters.teams.app import TeamsApp
from daimon.core.described.presentation import NOTEBOOK_AFTER
from daimon.core.ids import Platform
from daimon.core.notebooks import take_down
from daimon.core.turn.errors import AdmissionDenied

#: Each platform a person can ask from, how they learn a late result, and why.
ENDING: dict[str, tuple[Literal["wake", "in_call"], str]] = {
    "discord": ("wake", "a thread outlives the call"),
    "slack": ("wake", "a thread outlives the call"),
    "teams": ("in_call", "Teams' follow-up cancels a job_finished wake before it runs"),
    "web": ("in_call", "a wake is addressed by a chat platform; web notices are not kept"),
    "cli": ("in_call", "a terminal session has no place that outlives the call"),
}


def test_every_platform_has_an_ending_and_a_place_is_only_where_a_wake_runs() -> None:
    assert set(ENDING) == set(get_args(Platform)), "a new platform needs a stated ending"
    wake = {name for name, (how, _) in ENDING.items() if how == "wake"}
    place = take_down.Place.model_fields["platform"].annotation
    assert set(get_args(place)) == wake, "a place is a thread whose wake runs, and nothing else"


async def test_teams_cancels_the_wake_that_would_tell_the_result() -> None:
    """Why Teams has no place: its own follow-up refuses the reason the result's wake has."""
    app: Any = SimpleNamespace()
    row: Any = SimpleNamespace(reason="job_finished")
    with pytest.raises(AdmissionDenied):
        await TeamsApp._run_continuation(app, row, "seed", uuid.uuid4(), None)  # pyright: ignore[reportPrivateUsage]


def test_the_in_call_words_promise_retries_and_give_a_step_without_daimon() -> None:
    words = take_down.UNRESOLVED
    assert "I'll keep trying" in words and "Open the link" in words
    assert "ask an admin or an owner" in words and "in the chat" not in words
    assert "in the chat where you asked" in take_down.UNRESOLVED_IN_CHAT
    assert 20.0 < take_down.IN_CALL < take_down.LEASE.total_seconds(), (
        "longer than the host's own start-up limit, and inside the claim's lease"
    )


# --- Promise sentences ----------------------------------------------------------

ROOT = Path(__file__).resolve().parents[2]
_SNAPSHOTS = ROOT / "packages/adapters/mcp/tests/__snapshots__/test_tool_schema_snapshot"
_D = "packages/data/tests/test_notebook_take_down.py::"
_M = "packages/adapters/mcp/tests/test_demo_workspace_tool.py::"
_JOURNEY = _M + "test_on_the_real_host_undo_takes_down_only_the_version_its_publish_made"
_SCHEDULER = _M + "test_on_the_real_host_the_scheduler_finishes_an_undo_and_tells_the_chat"
_APPROVED = (
    "packages/adapters/mcp/tests/tools/test_j10_notebook_approval_e2e.py::"
    "test_an_approved_publish_is_journaled_for_the_person_who_asked"
)
_WINDOW = _D + "test_the_window_stops_a_new_claim_but_not_one_already_made"
_HOST_LATER = (
    "apps/notebook-host/tests/test_publication.py::"
    "test_a_stale_or_repeated_take_down_leaves_a_later_publication_alone"
)
_FREES = _D + "test_a_proved_not_current_settles_and_frees_the_next_ask"
_WAKE = (
    "tests/parity/test_notebook_take_down_wake.py::"
    "test_a_take_down_result_reaches_the_adapters_follow_up_once"
)

#: Each sentence a person or the agent reads that promises Undo behaviour, by a fragment of
#: it, and the tests that run what it promises. A new promise fails
#: `test_every_undo_promise_names_a_test_that_exists` until it is listed here.
UNDO_CLAIMS: Mapping[str, tuple[str, ...]] = {
    # docs/isolation.md
    "can ask the agent to undo it for 30 days": (_JOURNEY, _WINDOW),
    "Undo takes down only the version that publish made": (_JOURNEY,),
    "Notebooks a routine or a key published have no Undo": (_JOURNEY, _APPROVED),
    "Undo does not stop a data upload that was already sent": (_JOURNEY,),
    # The agent's guidance: the publish tools and the approval's wake
    "which you keep to yourself for": (_JOURNEY, _APPROVED),
    "keep change to yourself for undo_change": (_APPROVED,),
    "Undo does not stop a data upload already made": (_JOURNEY,),
    "Only a person's read-only publish has an Undo": (_JOURNEY, _APPROVED),
    # The Undo tool
    "Undo a change made for the person asking": (_JOURNEY,),
    "Only the person who made the change can undo it, once, within 30 days": (
        _D + "test_another_person_or_workspace_gets_one_answer_before_any_host_call",
        _D + "test_asks_at_once_make_one_claim_and_one_request",
        _WINDOW,
    ),
    "A notebook is taken down only while it is still the version that change": (_JOURNEY,),
    # What the person is told
    "To take this version down again, ask me to undo it": (_JOURNEY,),
    "That works for 30 days, and it does not bring back an earlier version": (
        _WINDOW,
        _JOURNEY,
    ),
    "This one has no Undo": (_JOURNEY, _APPROVED),
    "I'll keep trying": (
        _SCHEDULER,
        _D + "test_old_claims_that_never_settle_do_not_starve_a_newer_one",
    ),
    "tell you in the chat where you asked": (
        _WAKE,
        _D + "test_one_destination_whichever_path_asks_first",
    ),
    "The 30-day Undo window has ended": (_WINDOW,),
    "This published version was taken down": (_JOURNEY, _SCHEDULER),
    "A later publication is not affected": (_JOURNEY, _HOST_LATER),
    "This request left it alone": (_JOURNEY, _HOST_LATER),
    "it may publish later; ask me to undo it after that": (_JOURNEY, _FREES),
    "An upload still in progress may appear later; undo it after that": (_JOURNEY, _FREES),
    "Ask me to take down the notebook that's there now": (_JOURNEY,),
}


#: What marks a sentence as a promise about Undo, in every paragraph of every source.
_PROMISE = re.compile(
    r"undo|take.{0,4}down|keep trying|tell you|30.days?|earlier (version|one)|"
    r"later publication|publish later|appear later|left it alone",
    re.I,
)
#: Sentences the marker finds that promise nothing about Undo.
NOT_UNDO: frozenset[str] = frozenset(
    {"Deleted memories keep their MA version history for 30 days."}
)


def _description(tool: str) -> str:
    """A tool's description as the model reads it; the snapshot test keeps it current."""
    name = f"test_rendered_tool_schema_matches_snapshot[{tool}].json"
    found = json.loads((_SNAPSHOTS / name).read_text())["description"]
    return "\n".join(found) if isinstance(found, list) else found


def _promises() -> list[str]:
    texts = (
        (ROOT / "docs/isolation.md").read_text(),
        PUBLISH_TEXT, NOTEBOOK_AFTER, UNDO_NOTE, EDITABLE_NOTE, *take_down.WORDS.values(),
        take_down.UNRESOLVED, take_down.UNRESOLVED_IN_CHAT, take_down.EXPIRED,
        _description("undo_change"), _description("create_notebook_upload_url"),
    )  # fmt: skip
    return [
        sentence
        for text in texts
        for sentence in re.split(r"(?<=[.!?])\s+", " ".join(text.split()))
        if _PROMISE.search(sentence) and sentence not in NOT_UNDO
    ]


def _test_exists(node_id: str) -> bool:
    path, _, name = node_id.partition("::")
    file = ROOT / path
    return file.is_file() and any(
        isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name
        for node in ast.parse(file.read_text()).body
    )


def test_every_undo_promise_names_a_test_that_exists() -> None:
    promises = _promises()
    unmapped = [p for p in promises if not any(key in p for key in UNDO_CLAIMS)]
    assert not unmapped, f"map these promises to the tests that run them: {unmapped}"
    for key, tests in UNDO_CLAIMS.items():
        assert any(key in p for p in promises), f"stale promise: {key!r}"
        missing = [t for t in tests if not _test_exists(t)]
        assert not missing, f"{key!r} names tests that do not exist: {missing}"
